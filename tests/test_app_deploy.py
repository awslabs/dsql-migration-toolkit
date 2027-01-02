# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""``dsql-migration-toolkit deploy | status | destroy``, against an in-memory AWS. ``open`` is in
``test_app_open.py``, which uses the same one.

No test reaches AWS: :class:`FakeAws` stands in for the ``boto3.Session`` and records every
call, so a test can say what was NOT called as well as what was.
"""

from __future__ import annotations

import signal
import stat
import subprocess
import sys
from collections.abc import Sequence
from datetime import datetime, timedelta, timezone
from functools import lru_cache
from pathlib import Path
from types import SimpleNamespace
from typing import Any, Optional

import pytest
import yaml
from botocore import xform_name
from botocore.exceptions import ClientError, NoCredentialsError
from botocore.session import Session
from botocore.validate import ParamValidator

from dsql_migrator.cli import deploy as cli
from dsql_migrator.cli.main import main
from dsql_migrator.core import app_deploy, s3_provision
from dsql_migrator.core.app_jobs import RunningJob
from dsql_migrator.core.app_deploy import (
    Declined,
    DeployError,
    DeployRequest,
    UsageError,
)

ME = "111122223333"
REGION = "eu-west-1"
CLUSTER = "abcdefghijklmnopqrstuvwxyz"
DSQL_ARN = f"arn:aws:dsql:{REGION}:{ME}:cluster/{CLUSTER}"
CERT = f"arn:aws:acm:{REGION}:{ME}:certificate/real"
TEST_CERT = f"arn:aws:acm:{REGION}:{ME}:certificate/selfsigned"
NAME = "dsql-migration-toolkit"
SHOP = f"shop.x.{REGION}.rds.amazonaws.com"
WRITER = f"aurora.cluster-x.{REGION}.rds.amazonaws.com"
NOW = datetime(2026, 1, 2, 3, 4, 5, tzinfo=timezone.utc)
DEPLOY = Path(__file__).resolve().parent.parent / "deploy"
PUBLISHED = yaml.safe_load((DEPLOY / "cloudformation.yaml").read_text())["Parameters"][
    "ContainerImageUri"
]["Default"]


SERVICE = f"arn:aws:ecs:{REGION}:{ME}:service/{NAME}-cluster/{NAME}-Service-1"
LOGS = f"/ecs/{NAME}-mysql-dsql-migrator"
TASK = "0123456789abcdef0123456789abcdef"
SESSION = {"access": "session-manager"}
BALANCER = {"access": "load-balancer"}
PRIVATE_HOST = f"{CLUSTER}.dsql-fnh4.{REGION}.on.aws"
DSQL_SERVICE = f"com.amazonaws.{REGION}.dsql-fnh4"
# What the two stacks have one of, as far as the commands read it.
APP_RESOURCES = {
    "fargate": [
        {"LogicalResourceId": logical, "ResourceType": kind, "PhysicalResourceId": physical}
        for logical, kind, physical in (
            ("LogGroup", "AWS::Logs::LogGroup", LOGS),
            ("TargetGroup", "AWS::ElasticLoadBalancingV2::TargetGroup", "arn:tg"),
            ("Service", "AWS::ECS::Service", SERVICE))],
    "ec2": [{"LogicalResourceId": "AppHost", "ResourceType": "AWS::EC2::Instance",
             "PhysicalResourceId": "i-1", "ResourceStatus": "CREATE_COMPLETE",
             "LastUpdatedTimestamp": NOW}],
}
# The console of the EC2 host (its lines end in CR LF there), and what the host says on it.
BOOT = "[    0.000000] Linux version 6.1.0 (amzn2023)\r\n[    5.1] cloud-init: done\r\nlogin: "
READY = "\r\ndsql-migrator-host: ready\r\n"
FAILED = "\r\ndsql-migrator-host: install failed: get the app source\r\n"


_BOTOCORE = Session()
_MODELS: dict[str, Any] = {}


def _check_against_botocore(service: str, operation: str, kwargs: dict) -> None:
    """The fakes answer anything; botocore's own model says whether the call is a real one."""
    if service not in _MODELS:
        _MODELS[service] = _BOTOCORE.get_service_model(service)
    model = _MODELS[service]
    names = {xform_name(name): name for name in model.operation_names}
    shape = model.operation_model(names[operation]).input_shape
    report = ParamValidator().validate(kwargs, shape)
    assert not report.has_errors(), report.generate_report()


@lru_cache
def _defaults(template: bytes) -> list[tuple[str, str]]:
    parameters = yaml.safe_load(template)["Parameters"]
    return [(name, str(p["Default"])) for name, p in parameters.items() if "Default" in p]


@pytest.fixture(autouse=True)
def _no_region_from_this_shell(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("AWS_REGION", raising=False)
    monkeypatch.delenv("AWS_DEFAULT_REGION", raising=False)


def _error(code: str, operation: str = "Op", message: str = "no") -> ClientError:
    return ClientError({"Error": {"Code": code, "Message": message}}, operation)


_CIDRS = {"pub-a": "172.31.0.0/24", "pub-b": "172.31.1.0/24",
          "priv-a": "172.31.16.0/20", "priv-b": "172.31.32.0/20"}


def _subnet(name: str, az: str, table: str, **more: Any) -> dict:
    return {
        "SubnetId": f"subnet-{name}", "AvailabilityZone": f"{REGION}{az}", "State": "available",
        "CidrBlock": _CIDRS.get(name, "172.31.200.0/24"),
        "AvailableIpAddressCount": 200, "Tags": [{"Key": "Name", "Value": name}],
        "_table": table, **more,
    }


NAT = [{"DestinationCidrBlock": "10.0.0.0/16", "GatewayId": "local"},
       {"DestinationCidrBlock": "0.0.0.0/0", "NatGatewayId": "nat-1"}]
IGW = [{"DestinationCidrBlock": "0.0.0.0/0", "GatewayId": "igw-1"}]
TGW = [{"DestinationCidrBlock": "0.0.0.0/0", "TransitGatewayId": "tgw-1"}]
LOCAL = [{"DestinationCidrBlock": "10.0.0.0/16", "GatewayId": "local"}]


def _rule(group: str, port: int = 3307, **more: Any) -> dict:
    """An inbound rule for one TCP port; ``more`` says from where."""
    return {"GroupId": group, "IsEgress": False, "IpProtocol": "tcp", "FromPort": port,
            "ToPort": port, **more}


class FakeAws:
    """A ``boto3.Session`` for one account and region. ``errors[(service, operation)]`` makes
    a call fail; ``calls`` keeps every call."""

    region_name: Optional[str] = REGION

    def __init__(self) -> None:
        self.calls: list[tuple[str, str, dict]] = []
        self.errors: dict[tuple[str, str], Any] = {}
        self.cluster_status = "ACTIVE"
        self.dsql: dict[str, dict] = {CLUSTER: {}}  # by identifier: what differs from the first
        self.instances = {
            "shop": {
                "Engine": "mysql", "Endpoint": {"Address": SHOP, "Port": 3307},
                "VpcSecurityGroups": [
                    {"VpcSecurityGroupId": "sg-old", "Status": "removing"},
                    {"VpcSecurityGroupId": "sg-1", "Status": "active"},
                    {"VpcSecurityGroupId": "sg-2", "Status": "active"},
                ],
                "DBSubnetGroup": {"VpcId": "vpc-1"},
            }
        }
        self.clusters = {
            "aurora": {
                "Engine": "aurora-postgresql", "Port": 5432, "DBSubnetGroup": "group",
                "Endpoint": "aurora.cluster-x.eu-west-1.rds.amazonaws.com",
                "VpcSecurityGroups": [{"VpcSecurityGroupId": "sg-9", "Status": "active"}],
            }
        }
        self.vpc = {"OwnerId": ME, "CidrBlock": "172.31.0.0/16"}
        self.tables = {"main": LOCAL, "nat-a": NAT, "nat-b": NAT, "igw": IGW}
        self.subnets = [
            _subnet("pub-a", "a", "igw"), _subnet("pub-b", "b", "igw"),
            _subnet("priv-a", "a", "nat-a"), _subnet("priv-b", "b", "nat-b"),
            _subnet("db-a", "a", "main"), _subnet("db-b", "b", "main"),
        ]
        self.acls: dict[str, str] = {}
        self.certificates: dict[str, dict] = {
            CERT: {"Status": "ISSUED", "Type": "AMAZON_ISSUED",
                   "SubjectAlternativeNames": ["*.example.com"]},
        }
        self.tags: dict[str, list] = {}
        self.stacks: dict[str, dict] = {}
        self.change_set: Optional[dict] = None
        self.change_status = ("CREATE_COMPLETE", "")
        self.changes: list[dict] = [_change("Add", "LogGroup", "AWS::Logs::LogGroup")]
        self.outcome: list[tuple[str, str, str]] = []  # events after the execution
        self.final: Optional[str] = None
        self.events: list[dict] = []
        self.buckets: set[str] = set()
        self.findings: list[dict] = []  # what the validation of a change set found
        self.pending = 0  # reads of the change set before it is made
        self.offered = ["a", "b"]  # the zones that offer the host's instance type
        self.stopped: list[dict] = []  # the stopped ECS tasks
        self.rules: list[dict] = [_rule("sg-1", CidrIpv4="0.0.0.0/0", IsEgress=True)]
        self.tasks = (1, 1)  # running and desired, of the ECS service
        self.running: list[dict] = [_running()]  # its tasks that run or start
        self.endpoints: list[dict] = []  # the VPC's endpoints for Aurora DSQL
        self.targets: list[dict] = [{"State": "healthy"}]
        self.console: Any = BOOT + READY  # of the EC2 host; a list: one per read
        self.power = "running"

    @classmethod
    def _with(cls, **attributes: Any) -> "FakeAws":
        aws = cls()
        vars(aws).update(attributes)
        return aws

    def client(self, service: str, **kwargs: Any) -> "_Client":
        assert kwargs == {"region_name": REGION}
        return _Client(self, service)

    def names(self, *services: str) -> list[str]:
        return [op for service, op, _ in self.calls if not services or service in services]

    def last(self, operation: str) -> dict:
        return [kw for _, op, kw in self.calls if op == operation][-1]

    # --- answers ---
    def sts_get_caller_identity(self) -> dict:
        return {"Account": ME}

    def dsql_get_cluster(self, identifier: str) -> dict:
        if identifier not in self.dsql:
            raise _error("ResourceNotFoundException")
        return {"arn": DSQL_ARN.replace(CLUSTER, identifier), "status": self.cluster_status,
                **self.dsql[identifier]}

    def dsql_get_vpc_endpoint_service_name(self, identifier: str) -> dict:
        return {"serviceName": DSQL_SERVICE,
                "clusterVpcEndpoint": PRIVATE_HOST.replace(CLUSTER, identifier)}

    def dsql_list_clusters(self, nextToken: str = "") -> dict:
        rows = [{"identifier": i, "arn": DSQL_ARN.replace(CLUSTER, i)} for i in self.dsql]
        # Two pages here and below, so that a reader of the first one only is caught.
        return {"clusters": rows[1:]} if nextToken else {"clusters": rows[:1], "nextToken": "2"}

    def rds_describe_db_instances(self, DBInstanceIdentifier: str = "", Marker: str = "") -> dict:
        if not DBInstanceIdentifier:
            return self._rds_page(self.instances, "DBInstance", Marker)
        if DBInstanceIdentifier not in self.instances:
            raise _error("DBInstanceNotFound")
        return {"DBInstances": [self.instances[DBInstanceIdentifier]]}

    def rds_describe_db_clusters(self, DBClusterIdentifier: str = "", Marker: str = "") -> dict:
        if not DBClusterIdentifier:
            return self._rds_page(self.clusters, "DBCluster", Marker)
        if DBClusterIdentifier not in self.clusters:
            raise _error("DBClusterNotFoundFault")
        return {"DBClusters": [self.clusters[DBClusterIdentifier]]}

    @staticmethod
    def _rds_page(rows: dict, kind: str, marker: str) -> dict:
        named = [{f"{kind}Identifier": name, **row} for name, row in rows.items()]
        return {f"{kind}s": named[1:]} if marker else {f"{kind}s": named[:1], "Marker": "2"}

    def rds_describe_db_subnet_groups(self, DBSubnetGroupName: str = "", Marker: str = "") -> dict:
        row = {"DBSubnetGroupName": "group", "VpcId": "vpc-1"}
        if DBSubnetGroupName or Marker:
            return {"DBSubnetGroups": [row]}
        return {"DBSubnetGroups": [], "Marker": "2"}

    def ec2_describe_vpcs(self, VpcIds: list) -> dict:
        if VpcIds != ["vpc-1"]:
            raise _error("InvalidVpcID.NotFound")
        return {"Vpcs": [self.vpc]}

    def ec2_describe_vpc_endpoints(self, Filters: list, NextToken: str = "") -> dict:
        assert {f["Name"]: f["Values"] for f in Filters} == {
            "vpc-id": ["vpc-1"], "service-name": [DSQL_SERVICE]}
        return {"VpcEndpoints": self.endpoints} if NextToken else {
            "VpcEndpoints": [], "NextToken": "2"}

    def ec2_describe_route_tables(self, Filters: list, NextToken: str = "") -> dict:
        rows = []
        for name, routes in self.tables.items():
            associations: list[dict] = [
                {"SubnetId": s["SubnetId"]}
                for s in self.subnets if s["_table"] == name and name != "main"
            ]
            if name == "main":
                associations.append({"Main": True})
            rows.append({"Routes": routes, "Associations": associations})
        # Two pages, so that a reader of the first one only is caught.
        return {"RouteTables": rows[1:]} if NextToken else {
            "RouteTables": rows[:1], "NextToken": "2"}

    def ec2_describe_network_acls(self, Filters: list) -> dict:
        return {"NetworkAcls": [
            {"NetworkAclId": self.acls.get(s["SubnetId"], "acl-1"),
             "Associations": [{"SubnetId": s["SubnetId"]}]} for s in self.subnets]}

    def ec2_describe_subnets(
        self, Filters: Optional[list] = None, SubnetIds: Optional[list] = None
    ) -> dict:
        if SubnetIds:
            return {"Subnets": [s for s in self.subnets if s["SubnetId"] in SubnetIds]}
        assert Filters == [{"Name": "vpc-id", "Values": ["vpc-1"]}]
        return {"Subnets": self.subnets}

    def ec2_describe_security_group_rules(self, Filters: list, NextToken: str = "") -> dict:
        (only,) = Filters
        assert only["Name"] == "group-id"
        rows = [r for r in self.rules if r["GroupId"] in only["Values"]]
        return {"SecurityGroupRules": rows[1:]} if NextToken else {
            "SecurityGroupRules": rows[:1], "NextToken": "2"}

    def ec2_describe_instance_type_offerings(self, LocationType: str, Filters: list) -> dict:
        assert LocationType == "availability-zone"
        assert Filters == [{"Name": "instance-type", "Values": ["t3.large"]}]
        return {"InstanceTypeOfferings": [{"Location": f"{REGION}{z}"} for z in self.offered]}

    def acm_describe_certificate(self, CertificateArn: str) -> dict:
        if CertificateArn not in self.certificates:
            raise _error("ResourceNotFoundException")
        return {"Certificate": self.certificates[CertificateArn]}

    def acm_list_certificates(self, CertificateStatuses: list) -> dict:
        assert CertificateStatuses == ["ISSUED"]
        return {"CertificateSummaryList": [
            {"CertificateArn": arn, "Type": c["Type"], "NotAfter": c.get("NotAfter")}
            for arn, c in self.certificates.items()]}

    def acm_list_tags_for_certificate(self, CertificateArn: str) -> dict:
        return {"Tags": self.tags.get(CertificateArn, [])}

    def acm_import_certificate(self, Certificate: bytes, PrivateKey: bytes, Tags: list) -> dict:
        self.add_test_certificate(TEST_CERT, NOW + timedelta(days=365))
        assert Tags == self.tags[TEST_CERT]
        return {"CertificateArn": TEST_CERT}

    def acm_delete_certificate(self, CertificateArn: str) -> dict:
        del self.certificates[CertificateArn]
        return {}

    def add_test_certificate(self, arn: str, expires: datetime) -> None:
        self.certificates[arn] = {
            "Status": "ISSUED", "Type": "IMPORTED", "NotAfter": expires,
            "Subject": "CN=mysql-dsql-migrator.test", "Issuer": "mysql-dsql-migrator.test"}
        self.tags[arn] = [{"Key": "Name", "Value": "mysql-dsql-migrator-test-selfsigned"}]

    def s3_head_bucket(self, Bucket: str, ExpectedBucketOwner: str) -> dict:
        assert ExpectedBucketOwner == ME
        if Bucket not in self.buckets:
            raise _error("404")
        return {}

    def s3_create_bucket(self, Bucket: str, **_: Any) -> dict:
        self.buckets.add(Bucket)
        return {}

    def s3_put_object(self, Bucket: str, Key: str, Body: bytes, ExpectedBucketOwner: str) -> dict:
        assert ExpectedBucketOwner == ME
        return {}

    def _stack(self, name: str) -> dict:
        for stack in self.stacks.values():
            if name in (stack["StackName"], stack["StackId"]):
                return stack
        raise _error("ValidationError", "DescribeStacks", f"Stack with id {name} does not exist")

    def cloudformation_describe_stacks(self, StackName: str = "", NextToken: str = "") -> dict:
        if StackName:
            return {"Stacks": [_as_described(self._stack(StackName))]}
        every = [_as_described(stack) for stack in self.stacks.values()]
        return {"Stacks": every[1:]} if NextToken else {"Stacks": every[:1], "NextToken": "2"}

    def cloudformation_list_stacks(self) -> dict:
        return {"StackSummaries": list(self.stacks.values())}

    def cloudformation_create_change_set(self, **kwargs: Any) -> dict:
        name = kwargs["StackName"]
        if name not in self.stacks:
            assert kwargs["ChangeSetType"] == "CREATE"
            self.add_stack(name, "REVIEW_IN_PROGRESS", {})
        self.change_set = kwargs
        return {"Id": f"arn:cs/{kwargs['ChangeSetName']}", "StackId": self.stacks[name]["StackId"]}

    def cloudformation_describe_change_set(
        self, ChangeSetName: str, StackName: str, NextToken: str = ""
    ) -> dict:
        if not self.change_set or self.change_set["ChangeSetName"] != ChangeSetName:
            raise _error("ChangeSetNotFound")
        if self.pending:
            self.pending -= 1
            return {"StackId": self._stack(StackName)["StackId"], "Status": "CREATE_IN_PROGRESS"}
        status, reason = self.change_status
        half = len(self.changes) // 2
        return {
            "StackId": self._stack(StackName)["StackId"], "Status": status, "StatusReason": reason,
            "Changes": self.changes[half:] if NextToken else self.changes[:half],
            **({} if NextToken else {"NextToken": "2"}),
        }

    def cloudformation_describe_events(self, ChangeSetName: str, NextToken: str = "") -> dict:
        assert self.change_set, "the events go with the change set"
        assert ChangeSetName == f"arn:cs/{self.change_set['ChangeSetName']}"
        return {"OperationEvents": self.findings} if NextToken else {
            "OperationEvents": [{"EventType": "STACK_EVENT"}], "NextToken": "2"}

    def cloudformation_delete_change_set(self, ChangeSetName: str, StackName: str) -> dict:
        self.change_set = None
        return {}

    def cloudformation_execute_change_set(
        self, ChangeSetName: str, StackName: str, ClientRequestToken: str
    ) -> dict:
        assert self.change_set and ClientRequestToken == ChangeSetName
        stack = self._stack(StackName)
        new = stack["StackStatus"] == "REVIEW_IN_PROGRESS"
        previous = {p["ParameterKey"]: p["ParameterValue"] for p in stack["Parameters"]}
        stack["Parameters"] = [
            {"ParameterKey": p["ParameterKey"],
             "ParameterValue": p.get("ParameterValue", previous.get(p["ParameterKey"]))}
            for p in self.change_set["Parameters"]]
        sent = {p["ParameterKey"] for p in stack["Parameters"]}
        if new:  # a stack also tells the parameters it took from the template's defaults
            stack["Parameters"] += [
                {"ParameterKey": name, "ParameterValue": value}
                for name, value in _defaults(self.last("put_object")["Body"]) if name not in sent]
        for event in self.outcome:
            self.event(*event)
        final = self.final or ("CREATE_COMPLETE" if new else "UPDATE_COMPLETE")
        self.event(stack["StackName"], final, "", stack=True)
        # What a reader of DescribeStacks sees right after the call: still the old status.
        stack["_next"] = final
        return {}

    def cloudformation_delete_stack(self, StackName: str) -> dict:
        stack = self._stack(StackName)
        if stack["StackStatus"] == "REVIEW_IN_PROGRESS":
            del self.stacks[stack["StackName"]]
            return {}
        for event in self.outcome:
            self.event(*event)
        self.event(stack["StackName"], self.final or "DELETE_COMPLETE", "", stack=True)
        if not self.final:
            del self.stacks[stack["StackName"]]
        return {}

    def cloudformation_describe_stack_events(self, StackName: str) -> dict:
        assert StackName.startswith("arn:")
        return {"StackEvents": self.events[::-1]}

    def cloudformation_list_stack_resources(self, StackName: str) -> dict:
        stack = self._stack(StackName)
        host = any(p["ParameterKey"] == "HostSubnetId" for p in stack["Parameters"])
        rows = [row for row in APP_RESOURCES["ec2" if host else "fargate"]
                if row["LogicalResourceId"] != "TargetGroup" or _has_balancer(stack)]
        return {"StackResourceSummaries": stack.get("_resources", rows)}

    def cloudformation_describe_stack_resources(self, StackName: str) -> dict:
        rows = self.cloudformation_list_stack_resources(StackName)["StackResourceSummaries"]
        return {"StackResources": rows}

    def ecs_describe_services(self, cluster: str, services: list) -> dict:
        assert (cluster, services) == (f"{NAME}-cluster", [SERVICE])
        return {"services": [dict(zip(("runningCount", "desiredCount"), self.tasks))]}

    def elbv2_describe_target_health(self, TargetGroupArn: str) -> dict:
        assert TargetGroupArn == "arn:tg"
        return {"TargetHealthDescriptions": [{"TargetHealth": t} for t in self.targets]}

    def ec2_get_console_output(self, InstanceId: str, Latest: bool) -> dict:
        assert InstanceId == "i-1" and Latest
        output = self.console
        if isinstance(output, list):
            output = output.pop(0) if len(output) > 1 else output[0]
        return {"InstanceId": InstanceId, **({"Output": output} if output else {})}

    def ec2_describe_instances(self, InstanceIds: list) -> dict:
        assert InstanceIds == ["i-1"]
        return {"Reservations": [{"Instances": [{"State": {"Name": self.power}}]}]}

    def ecs_list_tasks(self, cluster: str, desiredStatus: str, serviceName: str = "") -> dict:
        assert cluster == f"{NAME}-cluster"
        assert (desiredStatus, serviceName) in (("STOPPED", ""), ("RUNNING", SERVICE))
        rows = self.stopped if desiredStatus == "STOPPED" else self.running
        return {"taskArns": [t["taskArn"] for t in rows]}

    def ecs_describe_tasks(self, cluster: str, tasks: list) -> dict:
        assert tasks, "an empty list is refused"
        return {"tasks": [t for t in self.stopped + self.running if t["taskArn"] in tasks]}

    def ssm_start_session(self, Target: str, DocumentName: str, Parameters: dict) -> dict:
        return {"SessionId": "person-1", "TokenValue": "the-session-token",
                "StreamUrl": f"wss://ssmmessages.{REGION}.example.test/person-1"}

    # --- setup ---
    def event(self, logical: str, status: str, reason: str, stack: bool = False) -> None:
        arn = (self.stacks.get(logical) or next(iter(self.stacks.values())))["StackId"]
        self.events.append({
            "EventId": f"e{len(self.events)}", "LogicalResourceId": logical,
            "ResourceType": "AWS::CloudFormation::Stack" if stack else "AWS::X::Y",
            "PhysicalResourceId": arn if stack else f"id-{logical}", "ResourceStatus": status,
            "ResourceStatusReason": reason, "Timestamp": NOW})

    def add_stack(self, name: str, status: str, parameters: dict, **more: Any) -> dict:
        self.stacks[name] = {
            "StackName": name, "StackStatus": status,
            "StackId": f"arn:aws:cloudformation:{REGION}:{ME}:stack/{name}/1",
            "Parameters": [
                {"ParameterKey": k, "ParameterValue": v} for k, v in parameters.items()],
            "Outputs": [
                {"OutputKey": "AppUrl", "OutputValue": f"https://{name}-alb.example.test"},
                {"OutputKey": "LoadBalancerDns", "OutputValue": f"{name}-alb.example.test"}],
            **more}
        return self.stacks[name]

    def sent(self) -> dict[str, Any]:
        """The parameters of the last change set: a value, or ``...`` for a kept one."""
        return {
            p["ParameterKey"]: p.get("ParameterValue", ...)
            for p in self.last("create_change_set")["Parameters"]}


def _running(task: str = TASK, **container: Any) -> dict:
    """A task of the app's service; ``container`` says what differs from a healthy one."""
    return {
        "taskArn": f"arn:aws:ecs:{REGION}:{ME}:task/{NAME}-cluster/{task}", "createdAt": NOW,
        "containers": [
            {"name": "aws-guardduty-agent", "lastStatus": "RUNNING", "runtimeId": "other"},
            {"name": "app", "lastStatus": "RUNNING", "runtimeId": f"{task}-1",
             "healthStatus": "HEALTHY",
             "managedAgents": [{"name": "ExecuteCommandAgent", "lastStatus": "RUNNING"}],
             **container}]}


def _has_balancer(stack: dict) -> bool:
    return not {"HostSubnetId", "AppAccess"} & {
        p["ParameterKey"] for p in stack["Parameters"]
        if p["ParameterKey"] == "HostSubnetId" or p["ParameterValue"] == "session-manager"}


def _as_described(stack: dict) -> dict:
    """Only a stack with a load balancer has an address among its outputs."""
    return stack if _has_balancer(stack) else {**stack, "Outputs": []}


class _Client:
    def __init__(self, aws: FakeAws, service: str) -> None:
        self._aws, self._service = aws, service

    def __getattr__(self, operation: str) -> Any:
        if operation == "meta" and self._service == "ssm":
            return SimpleNamespace(endpoint_url=f"https://ssm.{REGION}.example.test")
        if operation.startswith("_") or operation == "meta":
            raise AttributeError(operation)
        answer = getattr(self._aws, f"{self._service}_{operation}")

        def call(**kwargs: Any) -> Any:
            self._aws.calls.append((self._service, operation, kwargs))
            _check_against_botocore(self._service, operation, kwargs)
            error = self._aws.errors.get((self._service, operation))
            if isinstance(error, list):
                error = error.pop(0) if error else None
            if error is not None:
                raise error
            return answer(**kwargs)

        return call


def _change(
    action: str, logical: str, kind: str, replacement: str = "False", scope: str = "Properties"
) -> dict:
    return {"Type": "Resource", "ResourceChange": {
        "Action": action, "LogicalResourceId": logical, "ResourceType": kind,
        "Replacement": replacement, "Scope": [scope] if action == "Modify" else []}}


class Person:
    """An :class:`app_deploy.Operator` with scripted answers (``None``: nobody to ask)."""

    def __init__(self, *answers: Any, interactive: bool = True) -> None:
        self.interactive = interactive
        self.answers = list(answers)
        self.asked: list[str] = []
        self.lines: list[str] = []

    @property
    def text(self) -> str:
        return "\n".join(self.lines)

    def say(self, text: str) -> None:
        self.lines.append(text)

    def _answer(self, question: str) -> Any:
        assert self.interactive, f"asked without anyone to answer: {question}"
        assert self.answers, f"unexpected question: {question}"
        self.asked.append(question)
        answer = self.answers.pop(0)
        if isinstance(answer, BaseException):
            raise answer
        return answer

    def confirm(self, question: str) -> bool:
        return self._answer(question)

    def choose(self, question: str, options: Sequence[str]) -> int:
        return self._answer("\n".join([question, *options]))

    def type_name(self, question: str) -> str:
        return self._answer(question)


@pytest.fixture(autouse=True)
def _fresh_bucket_choice(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(s3_provision, "_MANAGED_BUCKETS", {})
    monkeypatch.setattr(s3_provision, "_REGIONAL_REFUSED", {})


@pytest.fixture
def aws() -> FakeAws:
    return FakeAws()


def _openssl(command: list[str], **kwargs: Any) -> None:
    for option, text in (("-keyout", "PRIVATE"), ("-out", "CERT")):
        Path(command[command.index(option) + 1]).write_text(text)


def _deploy(
    aws: FakeAws, ask: Person, run: Any = _openssl, which: Any = lambda name: f"/bin/{name}",
    **options: Any,
) -> Any:
    request = DeployRequest(**options)
    return app_deploy.deploy(
        request, session=aws, ask=ask, sleep=lambda _: None, now=lambda: NOW, run=run,
        which=which)


FIRST = {"dsql": DSQL_ARN, "source": "shop", "certificate": CERT}
YES = {"yes": True}


def _nobody() -> Person:
    return Person(interactive=False)


def _changed_nothing(aws: FakeAws) -> bool:
    return not {
        "create_change_set", "execute_change_set", "import_certificate", "delete_stack",
        "put_object", "create_bucket",
    } & set(aws.names())


# --- A first deploy --------------------------------------------------------------------------


def test_first_deploy_finds_everything_from_the_cluster_and_the_source(aws: FakeAws) -> None:
    ask = Person(True)
    result = _deploy(aws, ask, **FIRST)
    assert aws.sent() == {
        "VpcId": "vpc-1", "AlbSubnetIds": "subnet-priv-a,subnet-priv-b",
        "ServiceSubnetIds": "subnet-priv-a,subnet-priv-b", "CertificateArn": CERT,
        "AssignPublicIp": "DISABLED", "AllowedIngressCidr": "172.31.0.0/16",
        "DsqlClusterArn": DSQL_ARN, "SourceDbSecurityGroupId": "sg-1", "SourceDbPort": "3307",
        "SourceDbHost": SHOP, "SourceDbEngine": "mysql", "AppAccess": "load-balancer",
    }
    made = aws.last("create_change_set")
    assert made["Capabilities"] == ["CAPABILITY_IAM", "CAPABILITY_NAMED_IAM"]
    assert made["ChangeSetType"] == "CREATE"
    # Every value says where it came from, the defaults included.
    assert "VpcId = vpc-1  (the source DB instance shop (mysql))" in ask.text
    assert "AllowedIngressCidr = 172.31.0.0/16  (the VPC's own range)" in ask.text
    assert "AlbScheme = internal  (the template's default)" in ask.text
    assert "--allow-cidr" in ask.text
    assert "+ LogGroup (AWS::Logs::LogGroup)" in ask.text
    assert f"03:04:05  CREATE_COMPLETE              {NAME}" in ask.text  # the progress
    # A checkout has no such program on the PATH, so what is printed starts it with uv.
    assert f"again: uv run {NAME} status --stack-name {NAME} --region {REGION}" in ask.text
    assert ask.asked == [f"Apply this to {NAME}?"]
    assert "App URL: https://" in ask.text and "It is internal" in ask.text
    assert "start at Connect" in ask.text
    assert result.created and result.inputs["subnets"] == ["subnet-priv-a", "subnet-priv-b"]


def test_the_template_is_staged_owner_checked_under_a_content_key(aws: FakeAws) -> None:
    _deploy(aws, Person(True), **FIRST)
    put = aws.last("put_object")
    assert put["Body"] == (DEPLOY / "cloudformation.yaml").read_bytes()
    assert put["Key"].startswith("cfn-templates/") and put["Key"].endswith("/cloudformation.yaml")
    assert aws.last("create_change_set")["TemplateURL"] == (
        f"https://{put['Bucket']}.s3.{REGION}.amazonaws.com/{put['Key']}")


def test_a_bucket_of_another_account_stops_the_deploy(aws: FakeAws) -> None:
    aws.errors["s3", "head_bucket"] = _error("403", "HeadBucket")
    with pytest.raises(DeployError, match="could not be staged"):
        _deploy(aws, Person(), **FIRST)
    assert "create_change_set" not in aws.names()


def test_a_port_and_group_come_from_an_aurora_cluster(aws: FakeAws) -> None:
    for source in ("aurora", "aurora.cluster-x.eu-west-1.rds.amazonaws.com:5432"):
        _deploy(FakeAws(), Person(True), **{**FIRST, "source": source})
    _deploy(aws, Person(True), **{**FIRST, "source": "aurora"})
    assert aws.sent()["SourceDbPort"] == "5432"
    assert aws.sent()["SourceDbSecurityGroupId"] == "sg-9"
    assert aws.sent()["VpcId"] == "vpc-1"


def _in_a_cluster(aws: FakeAws) -> str:
    """A reader instance of the Aurora cluster ``aurora``: its own endpoint."""
    reader = f"aurora-2.x.{REGION}.rds.amazonaws.com"
    aws.instances["aurora-2"] = {
        **aws.instances["shop"], "Engine": "aurora-postgresql", "DBClusterIdentifier": "aurora",
        "Endpoint": {"Address": reader, "Port": 5432}}
    return reader


def _connect_starts_with(aws: FakeAws) -> tuple:
    return tuple(aws.sent()[f"SourceDb{name}"] for name in ("Engine", "Host", "Port"))


@pytest.mark.parametrize("source", [
    "aurora", f"aurora.cluster-ro-x.{REGION}.rds.amazonaws.com",
    "aurora-2", f"aurora-2.x.{REGION}.rds.amazonaws.com:5432",
])
def test_connect_starts_with_the_writer_whatever_names_an_aurora_source(
    aws: FakeAws, source: str
) -> None:
    _in_a_cluster(aws)
    ask = Person(True)
    _deploy(aws, ask, **{**FIRST, "source": source})
    assert _connect_starts_with(aws) == ("postgres", WRITER, "5432")
    assert f"SourceDbHost = {WRITER}  (the source DB " in ask.text


@pytest.mark.parametrize("error", [_error("AccessDenied"), _error("DBClusterNotFoundFault"),
                                   _error("Throttling")])
def test_an_unreadable_cluster_leaves_the_instances_own_endpoint(
    aws: FakeAws, error: Exception
) -> None:
    reader = _in_a_cluster(aws)
    aws.errors["rds", "describe_db_clusters"] = error
    _deploy(aws, Person(True), **{**FIRST, "source": reader})
    assert _connect_starts_with(aws) == ("postgres", reader, "5432")


def test_a_source_that_is_not_in_rds_has_no_host_or_engine(aws: FakeAws) -> None:
    _deploy(aws, Person(True), dsql=DSQL_ARN, certificate=CERT, vpc_id="vpc-1",
            source_cidr="10.9.0.0/24", source_port=5432)
    assert not {"SourceDbHost", "SourceDbEngine"} & set(aws.sent())
    # Who knows them can give them, also over what --source found.
    given = {"SourceDbHost": "db.example.com", "SourceDbEngine": "postgres"}
    for options in ({"vpc_id": "vpc-1", "source_cidr": "10.9.0.0/24", "source_port": 5432},
                    {"source": "shop"}):
        aws = FakeAws()
        _deploy(aws, Person(True), dsql=DSQL_ARN, certificate=CERT, set=given, **options)
        assert _connect_starts_with(aws)[:2] == ("postgres", "db.example.com")


@pytest.mark.parametrize("host", ["a b", "$(id)", "`id`", "a;b", "a/b", "u:p@h", "${X}"])
def test_a_source_host_that_is_not_a_host_name_is_refused(aws: FakeAws, host: str) -> None:
    with pytest.raises(UsageError, match="SourceDbHost=.* must be a host name"):
        _deploy(aws, Person(), **FIRST, set={"SourceDbHost": host})
    assert _changed_nothing(aws)


@pytest.mark.parametrize("dsql", [DSQL_ARN, f"{CLUSTER}.dsql.{REGION}.on.aws", CLUSTER])
def test_the_cluster_by_arn_endpoint_or_identifier(aws: FakeAws, dsql: str) -> None:
    _deploy(aws, Person(True), **{**FIRST, "dsql": dsql})
    assert aws.sent()["DsqlClusterArn"] == DSQL_ARN


def test_the_region_of_the_cluster_wins_over_the_sessions(aws: FakeAws) -> None:
    aws.region_name = "us-west-2"
    _deploy(aws, Person(True), **FIRST)  # FakeAws.client asserts the region


def test_aws_region_wins_over_the_profiles_but_not_over_the_option(monkeypatch) -> None:
    # FAILS WITHOUT THE FIX: boto3 ignores AWS_REGION, so `status` looked in the profile's region.
    session = SimpleNamespace(region_name="us-east-1")
    assert app_deploy.session_region(None, session) == "us-east-1"
    monkeypatch.setenv("AWS_REGION", "ap-northeast-2")
    assert app_deploy.session_region(None, session) == "ap-northeast-2"
    assert app_deploy.session_region("eu-west-1", session) == "eu-west-1"


def test_region_conflicts_are_refused() -> None:
    for options, text in (
        ({"dsql": DSQL_ARN, "region": "us-east-1"}, "Leave --region out"),
        ({"dsql": DSQL_ARN, "source": "a.x.us-east-1.rds.amazonaws.com"}, "one region with both"),
    ):
        with pytest.raises(UsageError, match=text):
            _deploy(FakeAws(), Person(), **options)


def test_no_region_anywhere_is_a_usage_error(aws: FakeAws) -> None:
    aws.region_name = None
    with pytest.raises(UsageError, match="No AWS region"):
        _deploy(aws, Person(), **{**FIRST, "dsql": CLUSTER})


def test_a_source_outside_rds(aws: FakeAws) -> None:
    _deploy(aws, Person(True), dsql=DSQL_ARN, certificate=CERT, vpc_id="vpc-1",
            source_cidr="10.9.0.0/24", source_port=3306)
    sent = aws.sent()
    assert (sent["SourceDbCidr"], sent["SourceDbPort"]) == ("10.9.0.0/24", "3306")
    assert "SourceDbSecurityGroupId" not in sent
    assert aws.names("rds") == []


@pytest.mark.parametrize(
    ("options", "text"),
    [
        ({"dsql": DSQL_ARN, "vpc_id": "vpc-1", "source_port": 1}, "needs --source"),
        ({"source_port": 1}, "needs --source"),  # before the question which cluster
        ({**FIRST, "vpc_id": "vpc-1"}, "Give either --source, or --vpc-id"),
        ({**FIRST, "dsql": "my cluster"}, "not an Aurora DSQL cluster"),
        ({**FIRST, "source": "db.example.com"}, "not an RDS endpoint"),
        ({**FIRST, "source": "x.proxy-1.eu-west-1.rds.amazonaws.com"}, "custom or proxy"),
        ({**FIRST, "self_signed": True}, "not both"),
        ({**FIRST, "admin_email": "a@example.com"}, "EnableCognitoAuth=true .or --public"),
        ({**FIRST, "set": {"AlbScheme": "internet-facing"}}, "needs --allow-cidr"),
        ({**FIRST, "set": {"ContainerCpu": "4096"}}, "ContainerMemory is 8192 to 30720"),
        ({**FIRST, "set": {"ContainerMemory": "1500"}}, "ContainerMemory is 2048 to 8192"),
        ({**FIRST, "source_port": 0}, "Give either --source"),
        ({**FIRST, "admin_email": "a"}, "not an email"),
        ({**FIRST, "allow_cidr": "10.0.0.1/8"}, "not an IPv4 range"),
        ({**FIRST, "allow_cidr": "::/0"}, "IPv6"),
        ({**FIRST, "allow_cidr": "0.0.0.0/0"}, "whole internet"),
        ({**FIRST, "set": {"Nope": "1"}}, "has no parameter Nope"),
        ({**FIRST, "set": {"ContainerCpu": "3"}}, "must be one of 256"),
        ({**FIRST, "set": {"AppPort": "99999"}}, "at most 65535"),
        ({**FIRST, "set": {"AppPort": "x"}}, "must be a number"),
        ({**FIRST, "set": {"SourceSecretArn": "x"}}, "must match"),
        ({**FIRST, "stack_name": "Upper"}, "lower case"),
        ({**FIRST, "stack_name": "a" * 29}, "at most 28"),
        ({**FIRST, "stack_name": "dsql-cdc-x"}, "belong to the CDC stacks"),
        ({**FIRST, "stack_name": "mysql-dsql-cdc-x"}, "belong to the CDC stacks"),
        ({**FIRST, "stack_name": "internal-x"}, "cannot start with internal-"),
        ({**FIRST, "stack_name": "1x"}, "not a CloudFormation stack name"),
        ({**FIRST, "certificate": f"arn:aws:acm:us-east-1:{ME}:certificate/x"}, "one in eu-west-1"),
    ],
)
def test_usage_errors_exit_2_before_anything_is_made(
    aws: FakeAws, options: dict, text: str
) -> None:
    with pytest.raises(UsageError, match=text) as caught:
        _deploy(aws, Person(), **options)
    assert caught.value.exit_code == 2
    assert _changed_nothing(aws)


# --- Does the source let the app in? ---------------------------------------------------------


def _authorize(cidr: str, group: str = "sg-1", port: int = 3307) -> str:
    return ("  aws ec2 authorize-security-group-ingress --group-id "
            f"{group} --protocol tcp --port {port} --cidr {cidr} --region {REGION}")


A_AND_B = (_authorize("172.31.16.0/20"), _authorize("172.31.32.0/20"))


def _plan_and_end(ask: Person) -> tuple[str, str]:
    plan, end = ask.text.split("Applying.")
    return plan, end


def test_a_source_that_does_not_accept_the_app_gets_the_commands(aws: FakeAws) -> None:
    aws.rules += [
        _rule("sg-1", CidrIpv4="10.0.0.0/8"),  # another range
        _rule("sg-1", port=22, CidrIpv4="0.0.0.0/0"),  # another port
        _rule("sg-1", IpProtocol="udp", CidrIpv4="0.0.0.0/0"),
        _rule("sg-1", CidrIpv4="172.31.16.0/24"),  # a part of the subnet
        _rule("sg-1", CidrIpv6="::/0"),
        # The app's own group is new, so a rule by group is not for it.
        _rule("sg-1", ReferencedGroupInfo={"GroupId": "sg-app"}),
    ]
    ask = Person(True)
    _deploy(aws, ask, **FIRST, profile="my profile")
    for text in _plan_and_end(ask):
        for line in A_AND_B:
            assert f"{line} --profile 'my profile'" in text.splitlines()
        assert ("The source does not accept the app yet: no rule of sg-1, sg-2 lets in TCP 3307 "
                "from 172.31.16.0/20, 172.31.32.0/20. This tool does not change the source: "
                "someone who may change sg-1 runs:") in text
    plan, end = _plan_and_end(ask)
    assert "while the stack is being created" in plan
    assert "Next: open the app and start at Connect. The source does not accept" in end
    assert not [name for name in aws.names("ec2") if not name.startswith("describe_")]


@pytest.mark.parametrize("target", ["fargate", "ec2"])
def test_a_rule_for_the_apps_own_group_counts_once_there_is_one(
    aws: FakeAws, target: str
) -> None:
    # FAILS WITHOUT THE FIX: the end said that the source does not accept the app.
    group = "ServiceSecurityGroup" if target == "fargate" else "HostSecurityGroup"
    rows = [
        *APP_RESOURCES[target],
        {"LogicalResourceId": group, "ResourceType": "AWS::EC2::SecurityGroup",
         "PhysicalResourceId": "sg-app"}]
    APP = pytest.MonkeyPatch()
    APP.setitem(APP_RESOURCES, target, rows)
    try:
        aws.rules += [_rule("sg-2", ReferencedGroupInfo={"GroupId": "sg-app"})]
        aws.console = READY
        ask = Person(True)
        _deploy(aws, ask, **(FIRST if target == "fargate" else NEW_HOST))
    finally:
        APP.undo()
    plan, end = _plan_and_end(ask)
    assert "The source does not accept the app yet" in plan  # nobody knows the group yet
    assert "start at Connect. The source already accepts it." in end
    assert "authorize-security-group-ingress" not in end


def test_a_group_that_is_not_the_sources_is_said(aws: FakeAws) -> None:
    # FAILS WITHOUT THE FIX: "The source already accepts the app", which cannot reach it.
    aws.rules += [_rule("sg-2", CidrIpv4="172.31.0.0/16")]
    ask = Person(True)
    _deploy(aws, ask, **FIRST, set={"SourceDbSecurityGroupId": "sg-0elsewhere"})
    plan, end = _plan_and_end(ask)
    assert ("Note: SourceDbSecurityGroupId=sg-0elsewhere is not a security group of the source DB "
            "instance shop (mysql), which has sg-1, sg-2. The app can connect only to what has sg-0elsewhere.") in plan
    assert "already accepts" not in ask.text
    assert "The source has to accept TCP 3307 from the app's subnets." in end


@pytest.mark.parametrize("rules", [
    [_rule("sg-2", CidrIpv4="172.31.0.0/16")],  # not the group the app's own rule names
    [_rule("sg-1", port=0, ToPort=65535, CidrIpv4="0.0.0.0/0")],
    [_rule("sg-1", IpProtocol="-1", FromPort=-1, ToPort=-1, CidrIpv4="172.31.0.0/16")],
    [_rule("sg-1", CidrIpv4="172.31.16.0/20"), _rule("sg-2", CidrIpv4="172.31.32.0/20")],
    [_rule("sg-1", CidrIpv4=cidr)  # two halves of one subnet, and the other one
     for cidr in ("172.31.16.0/21", "172.31.24.0/21", "172.31.32.0/20")],
    [_rule("sg-1", CidrIpv4="172.31.0.0/16"), _rule("sg-1", PrefixListId="pl-1")],
])
def test_a_source_that_accepts_the_app_says_so(aws: FakeAws, rules: list) -> None:
    aws.rules += rules
    ask = Person(True)
    _deploy(aws, ask, **FIRST)
    plan, end = _plan_and_end(ask)
    assert ("The source already accepts the app: sg-1, sg-2 let in TCP 3307 from 172.31.16.0/20, "
            "172.31.32.0/20.") in plan
    assert "start at Connect. The source already accepts it." in end
    assert "authorize-security-group-ingress" not in ask.text and "has to" not in end


def test_only_what_is_not_covered_gets_a_command(aws: FakeAws) -> None:
    aws.rules.append(_rule("sg-1", CidrIpv4="172.31.16.0/20"))
    ask = Person(True)
    _deploy(aws, ask, **FIRST)
    plan, _ = _plan_and_end(ask)
    assert A_AND_B[1] in plan and A_AND_B[0] not in plan


def test_a_rule_added_during_the_deploy_is_seen_at_the_end(aws: FakeAws) -> None:
    class Adds(Person):
        def confirm(self, question: str) -> bool:
            aws.rules.append(_rule("sg-1", CidrIpv4="172.31.0.0/16"))
            return super().confirm(question)

    ask = Adds(True)
    _deploy(aws, ask, **FIRST)
    plan, end = _plan_and_end(ask)
    assert A_AND_B[0] in plan and A_AND_B[0] not in end
    assert "The source already accepts it." in end


def test_what_cannot_be_judged_is_said_with_the_commands(aws: FakeAws) -> None:
    aws.rules.append(_rule("sg-2", PrefixListId="pl-1"))
    ask = Person(True)
    _deploy(aws, ask, **FIRST)
    assert ("could not be told for certain: a rule of sg-2 names a prefix list. It has to let in "
            "TCP 3307 from 172.31.16.0/20, 172.31.32.0/20. This tool does not change the source: "
            "if a rule is missing, someone who may change sg-1 runs:") in ask.text
    assert A_AND_B[0] in ask.text


@pytest.mark.parametrize("error", ["UnauthorizedOperation", "InternalError", "ExpiredToken"])
def test_rules_that_cannot_be_read_do_not_stop_the_deploy(aws: FakeAws, error: str) -> None:
    aws.errors["ec2", "describe_security_group_rules"] = _error(error)
    ask = Person(True)
    assert _deploy(aws, ask, **FIRST).created
    assert "could not be told for certain" in ask.text and A_AND_B[0] in ask.text
    if error == "UnauthorizedOperation":
        assert "ec2:DescribeSecurityGroupRules was denied" in ask.text


def test_a_source_known_by_its_range_keeps_the_sentence(aws: FakeAws) -> None:
    ask = Person(True)
    _deploy(aws, ask, dsql=DSQL_ARN, certificate=CERT, vpc_id="vpc-1",
            source_cidr="10.9.0.0/24", source_port=3306)
    assert "The source has to accept TCP 3306 from the app's subnets." in ask.text
    assert "describe_security_group_rules" not in aws.names()


def test_an_update_looks_only_when_the_source_or_the_subnets_change(aws: FakeAws) -> None:
    for options, looks in (
        ({}, False), ({"source": "shop"}, False), ({"alb_subnets": ("subnet-priv-a",
                                                                   "subnet-priv-b")}, False),
        ({"subnets": ("subnet-priv-a", "subnet-priv-b")}, False),  # as it is
        ({"source": "aurora"}, True), ({"source_port": 3308}, True),
        ({"source_cidr": "10.9.0.0/24"}, False),
    ):
        aws = FakeAws()
        _deployed(aws)
        ask = Person(True)
        _deploy(aws, ask, **options)
        assert ("describe_security_group_rules" in aws.names()) is looks, options
        assert ("does not accept" in ask.text or "for certain" in ask.text) is looks, options
        assert "start at Connect" not in ask.text


def test_an_update_of_the_source_reads_the_subnets_it_keeps(aws: FakeAws) -> None:
    _deployed(aws)
    aws.rules += [_rule("sg-9", 5432, ReferencedGroupInfo={"GroupId": "sg-app"})]
    ask = Person(True)
    _deploy(aws, ask, source="aurora")
    for text in _plan_and_end(ask):
        assert "for certain: a rule of sg-9 names another security group" in text
        assert _authorize("172.31.16.0/20", "sg-9", 5432) in text
    # The subnets that change, with the source as it is: only the stack's own group is known.
    aws = FakeAws()
    _deployed(aws, ServiceSubnetIds="subnet-pub-a,subnet-pub-b")
    ask = Person(True)
    _deploy(aws, ask, subnets=("subnet-priv-a", "subnet-priv-b"))
    assert "only sg-2 was checked" in ask.text and _authorize("172.31.16.0/20", "sg-2") in ask.text


def test_the_ec2_hosts_one_subnet_is_checked(aws: FakeAws) -> None:
    ask = Person(True)
    _deploy(aws, ask, target="ec2", dsql=DSQL_ARN, source="shop")
    assert A_AND_B[0] in ask.text and A_AND_B[1] not in ask.text


# --- A list instead of --dsql and --source ---------------------------------------------------


OTHER = "zyxwvutsrqponmlkjihgfedcba"
OTHER_ARN = DSQL_ARN.replace(CLUSTER, OTHER)
_NO_VPC = {"VPCNetworkingEnabled": False, "InternetAccessGatewayEnabled": True,
           "VpcSecurityGroups": []}


def test_what_is_missing_is_chosen_from_a_list(
    shell: FakeAws, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    shell.dsql[OTHER] = {"status": "IDLE", "tags": {"Name": "orders"}}
    shell.clusters["docs"] = {**shell.clusters["aurora"], "Engine": "docdb"}
    shell.instances["graph"] = {**shell.instances["shop"], "Engine": "neptune"}
    shell.instances["aurora-1"] = {
        **shell.instances["shop"], "Engine": "aurora-postgresql", "DBClusterIdentifier": "aurora"}
    ask = Person(1, 0, True)
    monkeypatch.setattr(cli, "Terminal", lambda yes: ask)
    assert main(["deploy", "--certificate", CERT]) == 0
    assert ask.asked[:2] == [
        f"Which Aurora DSQL cluster in {REGION}?\n{CLUSTER} (ACTIVE)\n{OTHER} (orders, IDLE)",
        f"Which source database in {REGION}?\n"
        "DB cluster aurora (aurora-postgresql, vpc-1)\nDB instance shop (mysql, vpc-1)",
    ]
    assert "check --stack-name and --region" in ask.text
    # The choice goes where a typed value goes, the config file included.
    assert shell.sent()["DsqlClusterArn"] == OTHER_ARN
    assert shell.sent()["SourceDbPort"] == "5432"
    assert f"DsqlClusterArn = {OTHER_ARN}  (chosen from the list)" in ask.text
    config = cli.read_config(str(tmp_path / "deploy.toml"))
    assert (config["dsql"], config["source"]) == (OTHER_ARN, "aurora")


def test_a_number_means_the_same_cluster_each_time(aws: FakeAws) -> None:
    # AWS lists the clusters in another order on each call.
    for order in ((CLUSTER, OTHER), (OTHER, CLUSTER)):
        aws.dsql = {name: {"status": "ACTIVE"} for name in order}
        assert [c.value for c in app_deploy.list_dsql_clusters(
            app_deploy.Aws(aws, REGION))] == [CLUSTER, OTHER]


def test_the_only_one_is_used_and_said(aws: FakeAws) -> None:
    aws.clusters.clear()
    aws.dsql[OTHER] = {"status": "PENDING_SETUP"}
    ask = Person(True)
    result = _deploy(aws, ask, certificate=CERT)
    assert ask.asked == [f"Apply this to {NAME}?"]
    assert f"Using the Aurora DSQL cluster {CLUSTER} (ACTIVE), the only one in" in ask.text
    assert "Using the source database DB instance shop (mysql, vpc-1), the only one" in ask.text
    assert f"cannot use them:\n  - {OTHER}: it is PENDING_SETUP" in ask.text
    assert result.inputs["source"] == "shop" and aws.sent()["DsqlClusterArn"] == DSQL_ARN


@pytest.mark.parametrize("more", [YES, {"dry_run": True}])
def test_nobody_to_ask_gets_the_list_with_the_error(aws: FakeAws, more: dict) -> None:
    for given, needs, listed in (
        ({}, "needs --dsql .*check --stack-name and --region", f"  - {CLUSTER} (ACTIVE)"),
        ({"dsql": DSQL_ARN}, "needs --source ", "  - DB instance shop (mysql, vpc-1)"),
    ):
        # Without a certificate either: a wrong --region is what comes first.
        with pytest.raises(UsageError, match=needs) as caught:
            _deploy(aws, _nobody(), **given, **more)
        assert listed in str(caught.value).splitlines()
    assert _changed_nothing(aws)


@pytest.mark.parametrize("ask", [Person(), _nobody()])
def test_nothing_to_choose_from_says_what_is_needed(aws: FakeAws, ask: Person) -> None:
    aws.instances.clear()
    aws.clusters = {"express": {"Engine": "aurora-postgresql", "Status": "available", **_NO_VPC}}
    with pytest.raises(UsageError, match="(?s)needs --source.*express .*: it is in no VPC"):
        _deploy(aws, ask, dsql=DSQL_ARN, certificate=CERT, **YES)
    aws.clusters.clear()
    with pytest.raises(UsageError, match="(?s)needs --source.*has no MySQL or PostgreSQL"):
        _deploy(aws, ask, dsql=DSQL_ARN, certificate=CERT, **YES)
    aws.dsql.clear()
    with pytest.raises(UsageError, match="(?s)needs --dsql.*aws dsql create-cluster --region"):
        _deploy(aws, ask, source="shop", certificate=CERT, **YES)


@pytest.mark.parametrize("ask", [Person(), _nobody()])
@pytest.mark.parametrize("where", [
    ("dsql", "list_clusters"), ("rds", "describe_db_clusters"), ("rds", "describe_db_instances"),
])
def test_a_list_that_cannot_be_read_leaves_the_error(
    aws: FakeAws, where: tuple, ask: Person
) -> None:
    aws.errors[where] = _error("AccessDenied")
    given = {"source": "shop"} if where[0] == "dsql" else {"dsql": DSQL_ARN}
    with pytest.raises(UsageError, match=f"(?s)needs --{'dsql' if where[0] == 'dsql' else 'source'}"
                                         f".*could not be listed: .*{where[0]}:"):
        _deploy(aws, ask, certificate=CERT, **given, **YES)


def test_a_list_goes_without_what_cannot_be_read(aws: FakeAws) -> None:
    aws.errors["dsql", "get_cluster"] = _error("AccessDeniedException")
    aws.errors["rds", "describe_db_subnet_groups"] = _error("AccessDenied")
    assert [c.text for c in app_deploy.list_dsql_clusters(app_deploy.Aws(aws, REGION))] == [CLUSTER]
    assert [c.text for c in app_deploy.list_sources(app_deploy.Aws(aws, REGION))] == [
        "DB cluster aurora (aurora-postgresql)", "DB instance shop (mysql, vpc-1)"]


def test_a_long_list_of_clusters_is_not_read_one_by_one(aws: FakeAws) -> None:
    aws.dsql = {f"{i:026d}": {} for i in range(21)}
    assert len(app_deploy.list_dsql_clusters(app_deploy.Aws(aws, REGION))) == 21
    assert "get_cluster" not in aws.names()


def test_a_command_line_that_cannot_work_stops_before_the_questions(aws: FakeAws) -> None:
    for options, text in (
        ({"public": True, "admin_email": "a@example.com"}, "needs --certificate"),
        ({"certificate": CERT, "set": {"AlbScheme": "internet-facing"}}, "needs --allow-cidr"),
    ):
        with pytest.raises(UsageError, match=text):
            _deploy(aws, Person(), **options)
    assert not aws.names("dsql", "rds")


def test_a_chosen_database_is_told_apart_from_another_of_its_name(aws: FakeAws) -> None:
    endpoint = "shop.cluster-x.eu-west-1.rds.amazonaws.com"
    aws.clusters = {"shop": {**aws.clusters["aurora"], "Endpoint": endpoint}}
    ask = Person(0, True)
    result = _deploy(aws, ask, dsql=DSQL_ARN, certificate=CERT)
    assert aws.sent()["SourceDbPort"] == "5432" and result.inputs["source"] == endpoint


def test_a_source_that_is_not_there_is_answered_with_the_ones_that_are(aws: FakeAws) -> None:
    with pytest.raises(DeployError) as caught:
        _deploy(aws, _nobody(), **{**FIRST, "source": "nope"}, **YES)
    assert str(caught.value).endswith(
        f"The source databases in {REGION}:\n  - DB cluster aurora (aurora-postgresql, vpc-1)\n"
        "  - DB instance shop (mysql, vpc-1)")
    # By an endpoint only its own kind is looked up, so the list can still be denied.
    aws.errors["rds", "describe_db_instances"] = _error("AccessDenied")
    with pytest.raises(DeployError, match="No RDS DB cluster nope") as caught:
        _deploy(aws, _nobody(), **{
            **FIRST, "source": "nope.cluster-x.eu-west-1.rds.amazonaws.com"}, **YES)
    assert "source databases" not in str(caught.value)
    aws = FakeAws._with(instances={}, clusters={})
    with pytest.raises(DeployError, match=f"{REGION} has no MySQL or PostgreSQL database in RDS"):
        _deploy(aws, _nobody(), **{**FIRST, "source": "nope"}, **YES)


# --- What discovery cannot tell --------------------------------------------------------------


@pytest.mark.parametrize(
    ("where", "error", "text"),
    [
        (("rds", "describe_db_instances"), "AccessDenied", "--vpc-id, --source-cidr"),
        (("ec2", "describe_subnets"), "UnauthorizedOperation", "may not read the VPC's subnets"),
        (("dsql", "get_cluster"), "AccessDeniedException", "dsql:GetCluster was denied"),
        (("cloudformation", "describe_stacks"), "AccessDenied", "may not read the stack"),
        (("dsql", "get_cluster"), "InternalServerException", "Could not read the Aurora DSQL"),
    ],
)
def test_a_denied_lookup_says_what_to_allow(
    aws: FakeAws, where: tuple, error: str, text: str
) -> None:
    aws.errors[where] = _error(error)
    with pytest.raises(DeployError, match=text) as caught:
        _deploy(aws, Person(), **FIRST)
    assert caught.value.exit_code == 1 and _changed_nothing(aws)


def test_the_error_codes_are_the_ones_aws_answers() -> None:
    def code(service: str, shape: str) -> str:
        shape_model = _BOTOCORE.get_service_model(service).shape_for(shape)
        return shape_model.metadata.get("error", {}).get("code", shape)

    assert code("rds", "DBInstanceNotFoundFault") == "DBInstanceNotFound"
    assert code("rds", "DBClusterNotFoundFault") == "DBClusterNotFoundFault"
    assert code("cloudformation", "ChangeSetNotFoundException") == "ChangeSetNotFound"
    assert code("cloudformation", "InvalidChangeSetStatusException") == "InvalidChangeSetStatus"
    assert code("acm", "ResourceNotFoundException") == "ResourceNotFoundException"
    assert code("dsql", "ResourceNotFoundException") == "ResourceNotFoundException"


@pytest.mark.parametrize("error", [_error("ExpiredToken"), NoCredentialsError()])
def test_missing_credentials_say_to_sign_in(aws: FakeAws, error: Exception) -> None:
    aws.errors["sts", "get_caller_identity"] = error
    with pytest.raises(app_deploy.CredentialsError, match="Sign in again"):
        _deploy(aws, Person(), **FIRST)


def test_not_found_is_its_own_message(aws: FakeAws) -> None:
    with pytest.raises(DeployError, match="No RDS DB instance or DB cluster nope in eu-west-1"):
        _deploy(aws, Person(), **{**FIRST, "source": "nope"})
    with pytest.raises(DeployError, match="No Aurora DSQL cluster zzz in eu-west-1"):
        _deploy(aws, Person(), **{**FIRST, "dsql": "zzz"})


def test_a_source_or_cluster_the_tool_cannot_use(aws: FakeAws) -> None:
    aws.instances["shop"]["Engine"] = "oracle-ee"
    with pytest.raises(DeployError, match="runs oracle-ee"):
        _deploy(aws, Person(), **FIRST)
    other = DSQL_ARN.replace(ME, "999988887777")
    with pytest.raises(DeployError, match="belongs to account 999988887777"):
        _deploy(aws, Person(), **{**FIRST, "dsql": other})
    for aws.cluster_status in ("CREATING", "PENDING_SETUP"):
        with pytest.raises(DeployError, match=f"is {aws.cluster_status}"):
            _deploy(aws, Person(), **FIRST)


@pytest.mark.parametrize("source", ["aurora", "aurora-1"])
def test_a_cluster_without_a_vpc_is_not_waited_for(aws: FakeAws, source: str) -> None:
    # FAILS WITHOUT THE FIX: it asked "is it still being created?" of an available cluster.
    del aws.clusters["aurora"]["DBSubnetGroup"]
    aws.clusters["aurora"] |= {**_NO_VPC, "Status": "available"}
    aws.instances["aurora-1"] = {  # its instance, which RDS describes without those two
        "Engine": "aurora-postgresql", "Endpoint": {"Port": 5432}, "VpcSecurityGroups": [],
        "DBInstanceStatus": "available", "DBClusterIdentifier": "aurora"}
    with pytest.raises(DeployError, match="is in no VPC.*needs a source in a VPC") as caught:
        _deploy(aws, Person(), **{**FIRST, "source": source})
    message = str(caught.value)
    assert "Wait" not in message and "use VPC networking" in message
    assert "restore a snapshot" in message


def test_a_cluster_in_a_vpc_is_not_taken_for_one_without(aws: FakeAws) -> None:
    # RDS documents both facts for clusters made with express configuration only.
    aws.clusters["aurora"] |= {"Status": "available", "VPCNetworkingEnabled": False,
                               "InternetAccessGatewayEnabled": False}
    _deploy(aws, Person(True), **{**FIRST, "source": "aurora"})
    assert aws.sent()["SourceDbSecurityGroupId"] == "sg-9"


@pytest.mark.parametrize("change", [
    {"Status": "creating", **_NO_VPC},  # express configuration in a VPC: it moves there last
    {"Status": "creating", "Port": None},
])
def test_a_cluster_being_created_is_waited_for(aws: FakeAws, change: dict) -> None:
    aws.clusters["aurora"] |= change
    with pytest.raises(DeployError, match="still being created.*Wait until it is available"):
        _deploy(aws, Person(), **{**FIRST, "source": "aurora"})


def test_a_vpc_shared_from_another_account_is_refused(aws: FakeAws) -> None:
    aws.vpc["OwnerId"] = "999988887777"
    with pytest.raises(DeployError, match="shared from account 999988887777"):
        _deploy(aws, Person(), **FIRST)


def test_an_instance_and_an_unrelated_cluster_of_one_name(aws: FakeAws) -> None:
    aws.clusters["shop"] = aws.clusters["aurora"]
    with pytest.raises(UsageError) as caught:
        _deploy(aws, _nobody(), **FIRST, **YES)
    message = str(caught.value)
    assert "1. DB instance shop (mysql)" in message and "2. DB cluster shop" in message
    assert "endpoint of the one you mean as --source" in message
    _deploy(aws, Person(1, True), **FIRST)
    assert aws.sent()["SourceDbPort"] == "5432"
    # A cluster's own member of the same name is the same database: no question.
    aws = FakeAws()
    aws.clusters["shop"] = aws.clusters["aurora"]
    aws.instances["shop"]["DBClusterIdentifier"] = "shop"
    _deploy(aws, Person(True), **FIRST)
    assert aws.sent()["SourceDbPort"] == "5432"


@pytest.mark.parametrize(
    ("routes", "kind"),
    [
        (IGW, "public"), (NAT, "private"), (TGW, "private"), (LOCAL, "none"),
        ([{"DestinationCidrBlock": "0.0.0.0/0", "GatewayId": "vgw-1"}], "private"),
        ([{"DestinationCidrBlock": "0.0.0.0/0", "GatewayId": "vpce-1"}], "private"),
        ([{"DestinationCidrBlock": "0.0.0.0/0", "NetworkInterfaceId": "eni-1"}], "private"),
        ([{"DestinationCidrBlock": "0.0.0.0/0", "VpcPeeringConnectionId": "pcx-1"}], "none"),
        ([{**NAT[1], "State": "blackhole"}], "none"),
        ([{"DestinationIpv6CidrBlock": "::/0", "GatewayId": "igw-1"}], "none"),
    ],
)
def test_a_route_table_is_classified_by_its_default_route(routes: list, kind: str) -> None:
    assert app_deploy.classify_route_table(routes)[0] == kind


def test_a_subnet_with_no_association_uses_the_main_route_table(aws: FakeAws) -> None:
    subnets = {s.subnet_id: s.kind for s in app_deploy.read_subnets(
        app_deploy.Aws(aws, REGION), "vpc-1")}
    assert subnets["subnet-db-a"] == "none"
    aws.tables["main"] = NAT
    subnets = {s.subnet_id: s.kind for s in app_deploy.read_subnets(
        app_deploy.Aws(aws, REGION), "vpc-1")}
    assert subnets["subnet-db-a"] == "private" and subnets["subnet-pub-a"] == "public"


def test_subnets_the_load_balancer_cannot_use_are_left_out(aws: FakeAws) -> None:
    aws.subnets += [
        {**_subnet("zone", "a", "nat-a"), "AvailabilityZone": f"{REGION}-bio-1a"},
        _subnet("outpost", "a", "nat-a", OutpostArn="arn:x"),
        _subnet("six", "a", "nat-a", Ipv6Native=True),
        _subnet("new", "a", "nat-a", State="pending"),
    ]
    found = {s.subnet_id for s in app_deploy.read_subnets(app_deploy.Aws(aws, REGION), "vpc-1")}
    assert not found & {"subnet-zone", "subnet-outpost", "subnet-six", "subnet-new"}


def test_equivalent_subnets_are_not_a_question_and_a_full_one_is_skipped(aws: FakeAws) -> None:
    aws.subnets += [_subnet("spare-a", "a", "nat-a", AvailableIpAddressCount=4000)]
    aws.subnets[2]["AvailableIpAddressCount"] = 3
    ask = Person(True)
    _deploy(aws, ask, **FIRST)
    assert aws.sent()["ServiceSubnetIds"] == "subnet-spare-a,subnet-priv-b"
    assert "The only subnets that fit" not in ask.text


def test_a_full_private_subnet_does_not_move_the_task_to_public_ones_silently(
    aws: FakeAws,
) -> None:
    aws.subnets[2]["AvailableIpAddressCount"] = 5
    with pytest.raises(UsageError) as caught:
        _deploy(aws, _nobody(), **FIRST, **YES)
    message = str(caught.value)
    assert "subnet-priv-a" in message and "only 5 free addresses" in message
    assert "subnet-priv-b" in message and "public IP address" in message and "--subnets" in message
    with pytest.raises(Declined, match="--subnets"):
        _deploy(aws, Person(False), **FIRST)
    assert _changed_nothing(aws)
    ask = Person(True, True)
    _deploy(aws, ask, **FIRST)
    assert aws.sent()["AssignPublicIp"] == "ENABLED"
    assert "only 5 free addresses" in ask.text and "No private subnets" not in ask.text
    # The single host is moved no more silently than the task.
    aws = FakeAws()
    for subnet in aws.subnets[2:4]:
        subnet["AvailableIpAddressCount"] = 5
    aws.subnets[0]["MapPublicIpOnLaunch"] = True
    host = {"target": "ec2", "dsql": DSQL_ARN, "source": "shop"}
    with pytest.raises(UsageError, match="(?s)only 5 free addresses.*the host a public IP"):
        _deploy(aws, _nobody(), **host, **YES)
    _deploy(aws, Person(True, True), **host)
    assert aws.sent()["HostSubnetId"] == "subnet-pub-a"


@pytest.mark.parametrize("difference", ["gateway", "acl"])
def test_the_only_way_to_have_two_zones_is_used_and_noted(aws: FakeAws, difference: str) -> None:
    if difference == "gateway":
        aws.tables["nat-b"] = TGW
    else:
        aws.acls = {"subnet-priv-b": "acl-2"}
    for ask, more in ((Person(True), {}), (_nobody(), YES)):
        aws.stacks.clear()
        aws.events.clear()
        _deploy(aws, ask, **FIRST, **more)
        assert aws.sent()["ServiceSubnetIds"] == "subnet-priv-a,subnet-priv-b"
        assert "Note: The only subnets that fit the Fargate task differ in how" in ask.text
        assert ("transit gateway" if difference == "gateway" else "network ACL acl-2") in ask.text


def test_unlike_subnets_with_a_real_choice_are_asked_for(aws: FakeAws) -> None:
    aws.subnets += [_subnet("priv-c", "c", "nat-a")]
    aws.acls = {"subnet-priv-b": "acl-2", "subnet-priv-c": "acl-3"}
    with pytest.raises(UsageError, match="(?s)No 2 equivalent subnets.*acl-3.*--subnets"):
        _deploy(aws, _nobody(), **FIRST, **YES)
    ask = Person(2, True)
    _deploy(aws, ask, **FIRST)
    assert len(ask.asked[0].splitlines()) == 4  # the question, and a+b, a+c, b+c
    assert aws.sent()["ServiceSubnetIds"] == "subnet-priv-b,subnet-priv-c"


def _two_kinds(aws: FakeAws) -> None:
    aws.tables["tgw"] = TGW
    aws.subnets += [_subnet("tgw-a", "a", "tgw"), _subnet("tgw-b", "b", "tgw")]


def test_subnets_that_differ_are_asked_for(aws: FakeAws) -> None:
    _two_kinds(aws)
    ask = Person(1, True)
    _deploy(aws, ask, **FIRST)
    assert aws.sent()["ServiceSubnetIds"] == "subnet-tgw-a,subnet-tgw-b"
    assert "via a NAT gateway" in ask.asked[0] and "via a transit gateway" in ask.asked[0]


@pytest.mark.parametrize("difference", ["gateway", "acl"])
def test_subnets_that_differ_stop_an_unattended_run(aws: FakeAws, difference: str) -> None:
    if difference == "gateway":
        _two_kinds(aws)
    else:
        aws.subnets += [_subnet("app-a", "a", "nat-a"), _subnet("app-b", "b", "nat-b")]
        aws.acls = {"subnet-app-a": "acl-app", "subnet-app-b": "acl-app"}
    with pytest.raises(UsageError) as caught:
        _deploy(aws, _nobody(), **FIRST, **YES)
    message = str(caught.value)
    assert "1. subnet-" in message and "2. subnet-" in message and "--subnets" in message
    assert _changed_nothing(aws)


def test_a_vpc_with_public_subnets_only_gives_the_task_a_public_ip(aws: FakeAws) -> None:
    aws.subnets = aws.subnets[:2]
    ask = Person(True)
    _deploy(aws, ask, **FIRST)
    assert aws.sent()["AssignPublicIp"] == "ENABLED"
    assert aws.sent()["ServiceSubnetIds"] == "subnet-pub-a,subnet-pub-b"
    assert "with a public IP address (AssignPublicIp)" in ask.text


def test_no_egress_in_two_zones_stops_and_lists_the_subnets(aws: FakeAws) -> None:
    aws.subnets = aws.subnets[2:3] + aws.subnets[4:]
    with pytest.raises(DeployError, match="(?s)two Availability Zones.*subnet-db-a.*NAT gateway"):
        _deploy(aws, Person(), **FIRST)


@pytest.mark.parametrize(
    ("options", "text"),
    [
        ({"subnets": ("subnet-x", "subnet-priv-b")}, "subnet-x is not a usable subnet"),
        ({"subnets": ("subnet-priv-a",)}, "two different Availability Zones"),
        ({"subnets": ("subnet-db-a", "subnet-db-b")}, "cannot reach the public image registry"),
        ({"alb_subnets": ("subnet-pub-a", "subnet-priv-a", "subnet-priv-b")}, "one subnet per"),
    ],
)
def test_named_subnets_are_checked(aws: FakeAws, options: dict, text: str) -> None:
    with pytest.raises(UsageError, match=text):
        _deploy(aws, Person(), **FIRST, **options)


def test_the_task_only_runs_in_zones_the_load_balancer_serves(aws: FakeAws) -> None:
    aws.subnets += [_subnet("priv-c", "c", "nat-a")]
    with pytest.raises(UsageError, match="never gets traffic"):
        _deploy(aws, Person(), **FIRST, subnets=("subnet-priv-b", "subnet-priv-c"),
                alb_subnets=("subnet-priv-a", "subnet-priv-b"))
    _deploy(aws, Person(True), **FIRST, alb_subnets=("subnet-priv-b", "subnet-priv-c"))
    assert aws.sent()["ServiceSubnetIds"] == "subnet-priv-b,subnet-priv-c"


def test_the_task_only_runs_in_zones_with_fargate(
    aws: FakeAws, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setitem(app_deploy._FARGATE_ZONES, REGION, {"euw1-az2", "euw1-az3"})
    aws.subnets += [_subnet("priv-c", "c", "nat-a")]
    for subnet in aws.subnets:
        subnet["AvailabilityZoneId"] = f"euw1-az{'abc'.index(subnet['AvailabilityZone'][-1]) + 1}"
    _deploy(aws, Person(True), **FIRST)
    assert aws.sent()["ServiceSubnetIds"] == "subnet-priv-b,subnet-priv-c"
    with pytest.raises(UsageError, match="Fargate does not run .euw1-az1"):
        _deploy(aws, Person(), **{**FIRST, "stack_name": "other"},
                subnets=("subnet-priv-a", "subnet-priv-b"))


def test_every_cpu_size_of_the_template_has_its_memory_sizes(aws: FakeAws) -> None:
    template = app_deploy.load_template(app_deploy.APP_STACKS["fargate"])
    sizes = [str(v) for v in template.parameters["ContainerCpu"]["AllowedValues"]]
    assert list(app_deploy._FARGATE_MEMORY) == sizes
    _deploy(aws, Person(True), **FIRST, set={"ContainerCpu": "4096", "ContainerMemory": "8192"})


def test_subnets_without_egress_are_allowed_with_a_private_image(aws: FakeAws) -> None:
    ask = Person(True)
    _deploy(aws, ask, **FIRST, subnets=("subnet-db-a", "subnet-db-b"),
            set={"ContainerImageUri": f"{ME}.dkr.ecr.{REGION}.amazonaws.com/copy:1"})
    assert "VPC endpoints" in ask.text


# --- Public ----------------------------------------------------------------------------------


PUBLIC = {**FIRST, "public": True, "admin_email": "admin@example.com"}


def test_public_is_internet_facing_behind_cognito(aws: FakeAws) -> None:
    ask = Person(True)
    _deploy(aws, ask, **PUBLIC)
    sent = aws.sent()
    assert sent["AlbScheme"] == "internet-facing" and sent["EnableCognitoAuth"] == "true"
    assert sent["AlbSubnetIds"] == "subnet-pub-a,subnet-pub-b"
    assert sent["ServiceSubnetIds"] == "subnet-priv-a,subnet-priv-b"
    assert sent["AllowedIngressCidr"] == "0.0.0.0/0"
    assert sent["CognitoAdminEmail"] == "admin@example.com"
    assert "emailed a temporary password" in ask.text


def test_the_cognito_prefix_is_stable_valid_and_shows_no_account() -> None:
    prefix = app_deploy.cognito_domain_prefix(ME, REGION, "aws-cognito-amazon")
    assert prefix == app_deploy.cognito_domain_prefix(ME, REGION, "aws-cognito-amazon")
    assert prefix != app_deploy.cognito_domain_prefix(ME, REGION, "other")
    assert len(prefix) <= 63 and prefix.replace("-", "").isalnum() and prefix == prefix.lower()
    assert not [w for w in ("aws", "amazon", "cognito", ME) if w in prefix]


@pytest.mark.parametrize(
    ("options", "text"),
    [
        ({"certificate": None}, "needs --certificate"),
        ({"certificate": None, "self_signed": True}, "does not use a self-signed"),
        ({"admin_email": None}, "needs --admin-email"),
        ({"set": {"EnableCognitoAuth": "false"}}, "always asks for a Cognito sign-in"),
        ({"set": {"AlbScheme": "internal"}}, "--public sets AlbScheme"),
        ({"alb_subnets": ("subnet-priv-a", "subnet-priv-b")}, "no route to an internet gateway"),
        ({"certificate": TEST_CERT}, "self-signed certificate, which a public"),
    ],
)
def test_public_requirements(aws: FakeAws, options: dict, text: str) -> None:
    aws.add_test_certificate(TEST_CERT, NOW + timedelta(days=9))
    with pytest.raises(UsageError, match=text):
        _deploy(aws, Person(), **{**PUBLIC, **options})
    assert _changed_nothing(aws)


def test_public_needs_public_subnets_in_the_tasks_zones(aws: FakeAws) -> None:
    aws.subnets = aws.subnets[2:]
    with pytest.raises(DeployError, match="next to a public subnet in the same zones"):
        _deploy(aws, Person(), **PUBLIC)


def _three_zones(aws: FakeAws) -> None:
    aws.subnets += [_subnet("pub-c", "c", "igw"), _subnet("priv-c", "c", "nat-a")]


@pytest.mark.parametrize("why", ["full", "acl"])
def test_public_uses_the_zones_whose_public_subnets_fit(aws: FakeAws, why: str) -> None:
    _three_zones(aws)
    if why == "full":
        aws.subnets[0]["AvailableIpAddressCount"] = 3
    else:
        aws.acls = {"subnet-pub-a": "acl-2"}
    _deploy(aws, _nobody(), **PUBLIC, **YES)
    assert aws.sent()["AlbSubnetIds"] == "subnet-pub-b,subnet-pub-c"
    assert aws.sent()["ServiceSubnetIds"] == "subnet-priv-b,subnet-priv-c"


def test_public_with_a_full_public_subnet_names_it(aws: FakeAws) -> None:
    aws.subnets[0]["AvailableIpAddressCount"] = 3
    for more in ({}, {"subnets": ("subnet-priv-a", "subnet-priv-b")}):
        with pytest.raises(DeployError, match="subnet-pub-a .*only 3 free addresses"):
            _deploy(aws, _nobody(), **PUBLIC, **YES, **more)


def test_public_asks_once_for_unlike_task_and_load_balancer_subnets(aws: FakeAws) -> None:
    _two_kinds(aws)
    ask = Person(1, True)
    _deploy(aws, ask, **PUBLIC)
    assert "task in subnet-tgw-a" in ask.asked[0]
    assert "load balancer in subnet-pub-a" in ask.asked[0]
    assert aws.sent()["ServiceSubnetIds"] == "subnet-tgw-a,subnet-tgw-b"
    assert aws.sent()["AlbSubnetIds"] == "subnet-pub-a,subnet-pub-b"


def test_public_with_public_subnets_only_shares_them(aws: FakeAws) -> None:
    aws.subnets = aws.subnets[:2]
    _deploy(aws, _nobody(), **PUBLIC, **YES)
    assert aws.sent()["ServiceSubnetIds"] == aws.sent()["AlbSubnetIds"] == (
        "subnet-pub-a,subnet-pub-b")


# --- The certificate -------------------------------------------------------------------------


def _no_certificate() -> dict:
    return {**FIRST, **BALANCER, "certificate": None}


def test_a_self_signed_certificate_is_created_only_after_a_yes(aws: FakeAws) -> None:
    ask = Person(True, True)
    _deploy(aws, ask, **_no_certificate())
    assert "self-signed TEST certificate" in ask.asked[0] and "warn" in ask.asked[0]
    assert aws.sent()["CertificateArn"] == TEST_CERT
    assert "PRIVATE" not in ask.text
    assert "self-signed, so the browser warns" in ask.text


def test_no_to_the_certificate_question_creates_nothing(aws: FakeAws) -> None:
    with pytest.raises(Declined, match="--certificate"):
        _deploy(aws, Person(False), **_no_certificate())
    assert _changed_nothing(aws)


def test_yes_alone_does_not_mean_self_signed(aws: FakeAws) -> None:
    aws.add_test_certificate(TEST_CERT, NOW + timedelta(days=9))  # not even one that exists
    with pytest.raises(UsageError, match="--self-signed"):
        _deploy(aws, _nobody(), **_no_certificate(), **YES)
    assert _changed_nothing(aws)


def test_an_unexpired_test_certificate_is_used_again(aws: FakeAws) -> None:
    old = TEST_CERT + "-old"
    aws.add_test_certificate(old, NOW - timedelta(days=1))
    aws.add_test_certificate(TEST_CERT, NOW + timedelta(days=9))
    _deploy(aws, _nobody(), **{**_no_certificate(), "self_signed": True}, **YES)
    assert aws.sent()["CertificateArn"] == TEST_CERT
    assert "import_certificate" not in aws.names()


def test_only_this_tools_imported_certificates_are_used(aws: FakeAws) -> None:
    aws.add_test_certificate(TEST_CERT, NOW - timedelta(days=1))
    aws.add_test_certificate(TEST_CERT + "-theirs", NOW + timedelta(days=9))
    aws.tags[TEST_CERT + "-theirs"] = [{"Key": "Name", "Value": "other"}]
    assert app_deploy.find_self_signed(app_deploy.Aws(aws, REGION), NOW) is None


def test_the_private_key_file_is_0600_and_always_removed(aws: FakeAws) -> None:
    seen: list[Path] = []

    def run(command: list[str], **kwargs: Any) -> None:
        key = Path(command[command.index("-keyout") + 1])
        assert stat.S_IMODE(key.stat().st_mode) == 0o600
        assert stat.S_IMODE(key.parent.stat().st_mode) == 0o700
        seen.append(key)
        _openssl(command)
        if len(seen) == 2:
            raise KeyboardInterrupt
        if len(seen) == 3:
            raise subprocess.CalledProcessError(1, command)

    client = app_deploy.Aws(aws, REGION)
    app_deploy.import_self_signed(client, run)
    assert aws.last("import_certificate")["PrivateKey"] == b"PRIVATE"
    with pytest.raises(KeyboardInterrupt):
        app_deploy.import_self_signed(client, run)
    with pytest.raises(DeployError, match="exit code 1"):
        app_deploy.import_self_signed(client, run)
    aws.errors["acm", "import_certificate"] = _error("AccessDeniedException")
    with pytest.raises(DeployError, match="--certificate"):
        app_deploy.import_self_signed(client, run)
    assert len(seen) == 4 and not [k for k in seen if k.parent.exists()]


def test_no_openssl_says_so(aws: FakeAws) -> None:
    def run(*_: Any, **__: Any) -> None:
        raise FileNotFoundError("openssl")

    with pytest.raises(DeployError, match="needs the openssl command"):
        app_deploy.import_self_signed(app_deploy.Aws(aws, REGION), run)


def test_the_certificate_is_the_one_create_test_cert_sh_makes() -> None:
    script = (DEPLOY / "create_test_cert.sh").read_text(encoding="utf-8")
    config = script.split("<<EOF\n")[1].split("EOF\n")[0]
    assert app_deploy._OPENSSL_CONFIG == config.replace("${CN}", app_deploy._SELF_SIGNED_CN)
    assert "COMMON_NAME" in script and app_deploy._SELF_SIGNED_CN in script
    assert f"Key=Name,Value={app_deploy._SELF_SIGNED_TAG}" in script


@pytest.mark.skipif(not __import__("shutil").which("openssl"), reason="needs openssl")
def test_the_real_openssl_accepts_the_config(aws: FakeAws) -> None:
    app_deploy.import_self_signed(app_deploy.Aws(aws, REGION))
    sent = aws.last("import_certificate")
    assert sent["Certificate"].startswith(b"-----BEGIN CERTIFICATE")
    assert b"PRIVATE KEY" in sent["PrivateKey"]


@pytest.mark.parametrize(
    ("status", "advice", "not_said"),
    [
        ("PENDING_VALIDATION", "Finish its validation", "--self-signed"),
        ("EXPIRED", "Renew it in ACM.*--self-signed", "validation"),
        ("FAILED", "Name another with --certificate.*--self-signed", "validation"),
    ],
)
def test_a_certificate_must_be_issued(
    aws: FakeAws, status: str, advice: str, not_said: str
) -> None:
    aws.certificates[CERT]["Status"] = status
    with pytest.raises(DeployError, match=f"is {status}.*{advice}") as caught:
        _deploy(aws, Person(), **FIRST)
    assert not_said not in str(caught.value)
    with pytest.raises(DeployError, match=f"is {status}") as caught:
        _deploy(aws, Person(), **PUBLIC)
    assert "--self-signed" not in str(caught.value)
    del aws.certificates[CERT]
    with pytest.raises(DeployError, match="No ACM certificate"):
        _deploy(aws, Person(), **FIRST)


def test_a_domain_the_certificate_does_not_cover_is_noted(aws: FakeAws) -> None:
    ask = Person(True)
    _deploy(aws, ask, **FIRST, domain="App.Example.org")
    assert aws.sent()["AppDomainName"] == "app.example.org"
    assert "not app.example.org (--domain)" in ask.text
    # Without a domain the address is the load balancer's, which no certificate covers.
    ask = Person(True)
    _deploy(FakeAws(), ask, **FIRST)
    assert "covers *.example.com, but the app's address will be the load" in ask.text
    ask = Person(True)
    _deploy(FakeAws(), ask, **FIRST, domain="app.example.com")
    assert "browsers will warn" not in ask.text
    assert "--domain" not in ask.text.split("Values:")[1].split("Note:")[-1]


# --- Endings before anything is applied ------------------------------------------------------


@pytest.mark.parametrize("ending", [False, KeyboardInterrupt()])
def test_a_no_or_ctrl_c_takes_everything_back(aws: FakeAws, ending: Any) -> None:
    with pytest.raises((Declined, KeyboardInterrupt)):
        _deploy(aws, Person(True, ending), **_no_certificate())
    assert "execute_change_set" not in aws.names()
    assert aws.stacks == {} and aws.change_set is None and TEST_CERT not in aws.certificates


def test_a_no_keeps_a_certificate_that_was_there_before(aws: FakeAws) -> None:
    aws.add_test_certificate(TEST_CERT, NOW + timedelta(days=9))
    with pytest.raises(Declined):
        _deploy(aws, Person(False), **{**_no_certificate(), "self_signed": True})
    assert TEST_CERT in aws.certificates


def test_the_removal_is_announced_and_an_interrupted_one_names_what_is_left(
    aws: FakeAws,
) -> None:
    aws.errors["cloudformation", "delete_change_set"] = KeyboardInterrupt()
    ask = Person(True, Declined("no"))
    with pytest.raises(Declined, match="^no$"):  # the reason the run ended stays the reason
        _deploy(aws, ask, **_no_certificate())
    before, left = ask.text.split("there may be left:")
    assert "Removing what this run made" in before
    assert "change set dsql-toolkit-20260102030405" in left and "empty stack entry" in left
    assert TEST_CERT in left
    aws = FakeAws()
    aws.errors["acm", "delete_certificate"] = KeyboardInterrupt()
    ask = Person(True, False)
    with pytest.raises(Declined):
        _deploy(aws, ask, **_no_certificate())
    left = ask.text.split("there may be left:")[1]
    assert "change set" not in left and TEST_CERT in left and aws.stacks == {}


def test_the_removal_leaves_a_stack_that_was_deployed_since(aws: FakeAws) -> None:
    ask = Person()

    def answer(question: str) -> bool:
        aws.stacks[NAME]["StackStatus"] = "CREATE_IN_PROGRESS"  # someone else ran it
        return False

    ask.confirm = answer  # type: ignore[method-assign]
    with pytest.raises(Declined):
        _deploy(aws, ask, **FIRST)
    assert "delete_change_set" in aws.names() and "delete_stack" not in aws.names()


def test_ctrl_c_while_the_change_set_is_made(aws: FakeAws) -> None:
    real = aws.cloudformation_create_change_set

    def interrupted(**kwargs: Any) -> dict:
        real(**kwargs)
        raise KeyboardInterrupt

    aws.cloudformation_create_change_set = interrupted  # type: ignore[method-assign]
    aws.errors["cloudformation", "delete_change_set"] = [_error("InvalidChangeSetStatus")]
    with pytest.raises(KeyboardInterrupt):
        _deploy(aws, Person(), **FIRST)
    assert aws.stacks == {} and aws.change_set is None


def test_a_refused_change_set_is_removed_and_explained(aws: FakeAws) -> None:
    aws.change_status = ("FAILED", "Rule X did not pass")
    with pytest.raises(DeployError, match="Rule X did not pass"):
        _deploy(aws, Person(), **FIRST)
    assert aws.stacks == {} and aws.change_set is None


def test_what_the_validation_found_is_read_before_it_is_removed(aws: FakeAws) -> None:
    aws.change_status = ("FAILED", "Validation failed: use the DescribeEvents API")
    aws.findings = [
        {"LogicalResourceId": "CdcDeployRole", "ResourceType": "AWS::IAM::Role",
         "ValidationStatus": "FAILED", "ValidationFailureMode": "FAIL",
         "ValidationStatusReason": "it already exists"},
        {"LogicalResourceId": "Quota", "ValidationStatus": "FAILED",
         "ValidationFailureMode": "WARN", "ValidationStatusReason": "near"}]
    with pytest.raises(DeployError) as caught:
        _deploy(aws, Person(), **FIRST)
    message = str(caught.value)
    assert "CdcDeployRole (AWS::IAM::Role): it already exists" in message
    assert "Use another --stack-name" in message and "Quota" not in message
    assert aws.stacks == {} and aws.change_set is None
    aws.errors["cloudformation", "describe_events"] = _error("AccessDenied")
    with pytest.raises(DeployError, match="(?s)Validation failed.*Allow cloudformation:Describe"):
        _deploy(aws, Person(), **FIRST)


def test_a_change_set_still_being_made_is_waited_for(aws: FakeAws) -> None:
    aws.pending = 2
    ask = Person(True)
    assert _deploy(aws, ask, **FIRST).created and "+ LogGroup" in ask.text


def test_unreadable_outputs_do_not_fail_a_finished_deploy(aws: FakeAws) -> None:
    # Before: this stack, and two pages of the region's stacks.
    aws.errors["cloudformation", "describe_stacks"] = [None, None, None, _error("ExpiredToken")]
    ask = Person(True)
    assert _deploy(aws, ask, **FIRST).created
    assert "could not be read" in ask.text and f"status --stack-name {NAME}" in ask.text


def test_a_leftover_is_named_and_does_not_hide_the_reason(aws: FakeAws) -> None:
    aws.errors["cloudformation", "delete_change_set"] = _error("AccessDenied")
    aws.errors["acm", "delete_certificate"] = _error("ResourceInUseException")
    ask = Person(True, False)
    with pytest.raises(Declined):
        _deploy(aws, ask, **_no_certificate())
    assert "may be left in CloudFormation" in ask.text and f"{TEST_CERT} is left" in ask.text


def test_a_dry_run_applies_nothing_and_says_what_it_makes(aws: FakeAws) -> None:
    for ask in (Person(), _nobody()):
        result = _deploy(aws, ask, **_no_certificate(), dry_run=True)
        assert not result.created
        assert "uploads the template to its own S3 bucket (created if this account has" in ask.text
        assert "a dry run creates no certificate" in ask.text
        assert "+ LogGroup" in ask.text
        assert aws.stacks == {} and aws.change_set is None
    assert not {"import_certificate", "execute_change_set"} & set(aws.names())


def test_a_dry_run_keeps_a_review_stack_it_did_not_make(aws: FakeAws) -> None:
    aws.add_stack(NAME, "REVIEW_IN_PROGRESS", {})
    _deploy(aws, Person(), **FIRST, dry_run=True)
    assert NAME in aws.stacks and aws.change_set is None
    assert aws.last("create_change_set")["ChangeSetType"] == "CREATE"


def test_nobody_to_ask_needs_yes(aws: FakeAws) -> None:
    with pytest.raises(UsageError, match="Add --yes"):
        _deploy(aws, _nobody(), **FIRST)
    assert aws.calls == []
    assert _deploy(aws, _nobody(), **FIRST, **YES).created


# --- Following the stack ---------------------------------------------------------------------


def test_a_failed_create_shows_the_cause_first_and_what_to_do(aws: FakeAws) -> None:
    aws.outcome = [
        ("Alb", "CREATE_IN_PROGRESS", ""),
        ("Alb", "CREATE_FAILED", "limit exceeded"),
        ("Role", "CREATE_FAILED", "Resource creation cancelled"),
    ]
    aws.final = "ROLLBACK_COMPLETE"
    with pytest.raises(DeployError) as caught:
        _deploy(aws, Person(True), **FIRST)
    message = str(caught.value)
    assert message.startswith("What failed:\n  - Alb (AWS::X::Y): limit exceeded\n")
    assert "Role" not in message
    assert f"dsql-migration-toolkit destroy --stack-name {NAME} --region {REGION}" in message
    assert "delete_stack" not in aws.names()


BREAKER = "Error occurred during operation 'ECS Deployment Circuit Breaker was triggered'."


def _service_fails(aws: FakeAws, tasks: list[dict]) -> str:
    """A first deploy whose ECS service gives up; the message it ends with."""
    group = {"group": f"service:{NAME}-Service-1"}
    aws.stopped = [{"taskArn": f"t{i}", **group, **task} for i, task in enumerate(tasks)]
    aws.outcome = [("Service", "CREATE_FAILED", BREAKER)]
    aws.final = "ROLLBACK_COMPLETE"
    real = aws.event

    def event(logical: str, *args: Any, **kwargs: Any) -> None:
        real(logical, *args, **kwargs)
        if logical == "Service":
            aws.events[-1] |= {
                "ResourceType": "AWS::ECS::Service", "PhysicalResourceId":
                SERVICE}

    aws.event = event  # type: ignore[method-assign]
    with pytest.raises(DeployError) as caught:
        _deploy(aws, Person(True), **FIRST)
    return str(caught.value)


def test_a_service_that_gave_up_says_why_its_task_stopped(aws: FakeAws) -> None:
    # The rollback of a first create deletes the cluster, and the cause with it.
    old = {"stoppedAt": NOW + timedelta(hours=2), "stoppedReason": "Scaling activity initiated"}
    early = {"stoppedAt": NOW, "stoppedReason": "Task failed ELB health checks"}
    pull = "CannotPullContainerError: not found"
    late = {"stoppedAt": NOW + timedelta(hours=1), "stoppedReason": pull,
            "containers": [{"reason": pull}, {}]}
    other = {**late, "stoppedAt": NOW + timedelta(hours=3), "group": "family:x",
             "stoppedReason": "not the app"}
    message = _service_fails(aws, [old, early, late, other])
    assert f"{BREAKER} The app's task stopped: {pull}\n" in message
    assert f"destroy --stack-name {NAME}" in message


def test_a_service_that_gave_up_without_a_readable_cause_still_fails_clearly(aws: FakeAws) -> None:
    aws.errors["ecs", "list_tasks"] = _error("AccessDeniedException")
    assert f"{BREAKER}\n" in _service_fails(aws, [])
    assert f"{BREAKER}\n" in _service_fails(FakeAws(), [])


def _task(number: int, minutes: int, reason: str, **more: Any) -> dict:
    """A stopped task of the app's service, made ``minutes`` after :data:`NOW`."""
    made = NOW + timedelta(minutes=minutes)
    return {"taskArn": f"t{number}", "group": f"service:{NAME}-Service-1", "createdAt": made,
            "stoppedAt": made + timedelta(minutes=1), "stoppedReason": reason, **more}


def _watch_service(aws: FakeAws, stack: str, steps: dict[int, Any], *, polls: int = 60) -> Person:
    """Follow a stack whose ECS service is starting; ``steps`` happen at those polls."""
    arn = (aws.stacks.get(NAME) or aws.add_stack(NAME, stack, {}))["StackId"]
    aws.stacks[NAME]["_resources"] = APP_RESOURCES["fargate"]
    aws.event(NAME, stack, "", stack=True)
    for physical in ("", SERVICE):  # the first event of a create has no physical ID yet
        aws.event("Service", stack, "")
        aws.events[-1] |= {"ResourceType": "AWS::ECS::Service", "PhysicalResourceId": physical}
    waits: list[int] = []

    def sleep(_: float) -> None:
        waits.append(1)
        if len(waits) in steps:
            steps[len(waits)]()
        if len(waits) == polls:
            aws.event(NAME, "ROLLBACK_COMPLETE", "", stack=True)

    ask = Person()
    app_deploy.follow(
        app_deploy.Aws(aws, REGION), NAME, arn, set(), ask, profile="work", sleep=sleep)
    return ask


@pytest.mark.parametrize(("stack", "stop"), [
    ("CREATE_IN_PROGRESS", "delete-stack"), ("UPDATE_IN_PROGRESS", "cancel-update-stack")])
def test_the_first_failed_task_is_reported_while_the_service_starts(
    aws: FakeAws, stack: str, stop: str
) -> None:
    # FAILS WITHOUT THE FIX: nothing was said until the circuit breaker gave up.
    pull = "CannotPullContainerError: not found"
    aws.stopped = [  # of the version before: stopped by this update, and a crash before it
        _task(1, -60, "Scaling activity initiated by (deployment x)"), _task(2, -30, "crashed")]
    ask = _watch_service(aws, stack, {
        10: lambda: aws.stopped.append(_task(3, 1, pull, containers=[{"reason": pull}])),
        20: lambda: aws.stopped.append(_task(4, 3, pull, containers=[{"reason": pull}])),
        30: lambda: aws.stopped.append(_task(5, 5, "ResourceInitializationError: no route")),
    })
    said = [line for line in ask.lines if "The app's task stopped" in line]
    assert said == [f"  The app's task stopped: {pull}",
                    "  The app's task stopped: ResourceInitializationError: no route"]
    (next_line,) = [line for line in ask.lines if "two failed tasks in a row" in line]
    tail = f"--stack-name {NAME} --region {REGION} --profile work"
    assert f"To stop it now: aws cloudformation {stop} {tail}" in next_line
    assert ask.lines.index(said[0]) + 1 == ask.lines.index(next_line)
    assert "aws logs" not in ask.text  # no container of them ever started
    # Every 15 seconds, not on every poll.
    assert aws.names().count("list_tasks") <= 60 / 3


def test_a_crashed_container_shows_its_exit_code_and_the_log(aws: FakeAws) -> None:
    aws.stopped = [_task(1, 1, "Essential container in task exited",
                         stopCode="EssentialContainerExited", containers=[{"exitCode": 1}])]
    ask = _watch_service(aws, "CREATE_IN_PROGRESS", {})
    assert "  The app's task stopped: Essential container in task exited (exit code 1)" in ask.lines
    assert (f"  Its log: aws logs tail {LOGS} --since 15m --region {REGION} --profile work"
            in ask.lines)
    # ECS stopped this one itself: the code is the signal's, but it ran, so it has a log.
    aws.stopped = [_task(1, 1, "Task failed ELB health checks", containers=[{"exitCode": 143}])]
    aws.errors["cloudformation", "list_stack_resources"] = _error("AccessDenied")
    aws.events.clear()
    ask = _watch_service(aws, "UPDATE_IN_PROGRESS", {})
    assert "  The app's task stopped: Task failed ELB health checks" in ask.lines
    assert "exit code" not in ask.text and "Its log" not in ask.text


def test_a_watch_that_may_not_read_the_tasks_goes_on_without_them(aws: FakeAws) -> None:
    aws.errors["ecs", "list_tasks"] = _error("AccessDeniedException")
    ask = _watch_service(aws, "CREATE_IN_PROGRESS", {}, polls=200)
    assert aws.names().count("list_tasks") == 1
    assert "task stopped" not in ask.text and "No news for 10 minutes" in ask.text
    other = FakeAws()
    other.errors["ecs", "list_tasks"] = [_error("ThrottlingException"), None]
    other.stopped = [_task(1, 1, "crashed")]
    ask = _watch_service(other, "CREATE_IN_PROGRESS", {}, polls=200)
    assert ask.text.count("The app's task stopped: crashed") == 1
    assert "No news for 10 minutes" not in ask.text  # its guess is no longer needed


@pytest.mark.parametrize("stack", ["CREATE_IN_PROGRESS", "UPDATE_IN_PROGRESS",
                                   "UPDATE_ROLLBACK_IN_PROGRESS"])
def test_a_long_silence_says_where_to_look_and_how_to_stop(aws: FakeAws, stack: str) -> None:
    arn = aws.add_stack(NAME, stack, {})["StackId"]
    aws.event(NAME, stack, "", stack=True)
    aws.event("Service", stack.replace("_ROLLBACK", ""), "")
    aws.events[-1]["ResourceType"] = "AWS::ECS::Service"
    waits = []

    def sleep(_: float) -> None:
        waits.append(1)
        if len(waits) == 300:
            aws.event(NAME, "ROLLBACK_COMPLETE", "", stack=True)

    ask = Person()
    app_deploy.follow(app_deploy.Aws(aws, REGION), NAME, arn, set(), ask, profile=None, sleep=sleep)
    stop = {"CREATE_IN_PROGRESS": "delete-stack", "UPDATE_IN_PROGRESS": "cancel-update-stack"}
    said = [line for line in ask.lines if "No news for 10 minutes" in line]
    assert len(said) == (stack in stop)
    if said:
        assert f"{NAME}-cluster" in said[0]
        assert f"aws cloudformation {stop[stack]} --stack-name {NAME} --region {REGION}" in said[0]


@pytest.mark.parametrize("why_not", ["events keep coming", "no ECS service"])
def test_a_long_wait_without_a_starting_task_is_not_called_one(aws: FakeAws, why_not: str) -> None:
    # A busy stack is not silent, and the stack of an EC2 host has no ECS cluster to open.
    arn = aws.add_stack(NAME, "CREATE_IN_PROGRESS", {})["StackId"]
    aws.event(NAME, "CREATE_IN_PROGRESS", "", stack=True)
    service = why_not != "no ECS service"
    aws.event("Service" if service else "Host", "CREATE_IN_PROGRESS", "")
    if service:
        aws.events[-1]["ResourceType"] = "AWS::ECS::Service"
    waits = []

    def sleep(_: float) -> None:
        waits.append(1)
        if len(waits) == 300:
            aws.event(NAME, "CREATE_COMPLETE", "", stack=True)
        elif service and len(waits) % 100 == 0:
            aws.event(f"Other{len(waits)}", "CREATE_COMPLETE", "")

    ask = Person()
    app_deploy.follow(app_deploy.Aws(aws, REGION), NAME, arn, set(), ask, profile=None, sleep=sleep)
    assert len(waits) == 300 and "No news" not in ask.text


def test_failures_after_the_rollback_began_are_not_causes() -> None:
    stack = {"PhysicalResourceId": "s", "ResourceStatus": "UPDATE_ROLLBACK_IN_PROGRESS"}
    first = {"LogicalResourceId": "A", "ResourceStatus": "UPDATE_FAILED",
             "ResourceStatusReason": "why", "ResourceType": "T", "PhysicalResourceId": "a"}
    assert app_deploy.root_causes([first, stack, {**first, "LogicalResourceId": "B"}], "s") == [
        "A (T): why"]


def test_expired_credentials_while_waiting_say_the_stack_goes_on(aws: FakeAws) -> None:
    aws.errors["cloudformation", "describe_stack_events"] = [None, _error("ExpiredToken")]
    with pytest.raises(app_deploy.CredentialsError) as caught:
        _deploy(aws, Person(True, True), **_no_certificate())
    assert "goes on in AWS" in str(caught.value)
    assert f"status --stack-name {NAME}" in str(caught.value)
    # The stack is being created with it: nothing is taken back.
    assert TEST_CERT in aws.certificates and NAME in aws.stacks


def test_a_few_failed_reads_do_not_end_the_wait(aws: FakeAws) -> None:
    aws.errors["cloudformation", "describe_stack_events"] = [None, *[_error("Throttling")] * 4]
    assert _deploy(aws, Person(True), **FIRST).created
    other = FakeAws()
    other.errors["cloudformation", "describe_stack_events"] = [None, *[_error("Throttling")] * 5]
    with pytest.raises(DeployError, match="goes on in AWS"):
        _deploy(other, Person(True), **FIRST)


def test_ctrl_c_while_waiting_leaves_the_stack(aws: FakeAws) -> None:
    aws.errors["cloudformation", "describe_stack_events"] = [None, KeyboardInterrupt()]
    with pytest.raises(DeployError, match="Stopped watching. .* goes on in AWS"):
        _deploy(aws, Person(True), **FIRST)
    assert NAME in aws.stacks


@pytest.mark.parametrize("error", [ConnectionError("reset"), KeyboardInterrupt()])
def test_an_unanswered_execution_takes_nothing_back(aws: FakeAws, error: BaseException) -> None:
    aws.errors["cloudformation", "execute_change_set"] = error
    with pytest.raises(DeployError, match="not known whether"):
        _deploy(aws, Person(True, True), **_no_certificate())
    assert TEST_CERT in aws.certificates and aws.change_set is not None


def test_a_refused_execution_takes_everything_back(aws: FakeAws) -> None:
    aws.errors["cloudformation", "execute_change_set"] = _error("AccessDenied")
    with pytest.raises(DeployError, match="may not apply the change set"):
        _deploy(aws, Person(True, True), **_no_certificate())
    assert TEST_CERT not in aws.certificates and aws.stacks == {}


def test_an_execution_repeated_after_a_lost_answer_takes_nothing_back(aws: FakeAws) -> None:
    real = aws.cloudformation_execute_change_set

    def repeated(**kwargs: Any) -> dict:
        real(**kwargs)  # the first request ran; boto3 lost its answer and sent another
        raise _error("InvalidChangeSetStatus")

    aws.cloudformation_execute_change_set = repeated  # type: ignore[method-assign]
    with pytest.raises(DeployError, match=f"not known whether.*uv run {NAME} status"):
        _deploy(aws, Person(True, True), **_no_certificate())
    assert TEST_CERT in aws.certificates and NAME in aws.stacks
    assert not {"delete_change_set", "delete_certificate", "delete_stack"} & set(aws.names())


# --- Updates ---------------------------------------------------------------------------------


def _deployed(aws: FakeAws, name: str = NAME, status: str = "CREATE_COMPLETE", **more: str) -> dict:
    return aws.add_stack(name, status, {
        "VpcId": "vpc-1", "AlbSubnetIds": "subnet-priv-a,subnet-priv-b",
        "ServiceSubnetIds": "subnet-priv-a,subnet-priv-b", "CertificateArn": CERT,
        "AlbScheme": "internal", "AssignPublicIp": "DISABLED", "ContainerCpu": "4096",
        "ContainerMemory": "8192",
        "AllowedIngressCidr": "10.1.0.0/16", "DsqlClusterArn": DSQL_ARN,
        "SourceDbSecurityGroupId": "sg-2", "SourceDbCidr": "", "SourceDbPort": "3307",
        "EnableCognitoAuth": "false", "CognitoDomainPrefix": "", "CognitoAdminEmail": "",
        "AppPort": "8080", "ContainerImageUri": PUBLISHED, "GoneParameter": "x", **more})


def _older(image: str = PUBLISHED) -> str:
    return image.rpartition(":")[0] + ":0.0.1"


def test_an_update_keeps_what_was_not_given_and_moves_the_image(aws: FakeAws) -> None:
    _deployed(aws, ContainerImageUri=_older())
    aws.changes = [_change("Modify", "Service", "AWS::ECS::Service")]
    ask = Person(True)
    result = _deploy(aws, ask)
    sent = aws.sent()
    assert sent.pop("ContainerImageUri") == PUBLISHED
    assert set(sent.values()) == {...} and "GoneParameter" not in sent
    assert "BedrockRegion" not in sent  # new in this template: its default applies
    assert "BedrockRegion = " in ask.text and "(new in this version" in ask.text
    assert aws.last("create_change_set")["ChangeSetType"] == "UPDATE"
    assert f"ContainerImageUri = {_older()} -> {PUBLISHED}  (this checkout's version)" in ask.text
    assert "a Full Load or Validation running in it is interrupted" in ask.text
    assert "OLDER" not in ask.text
    assert not result.created
    # Neither --dsql nor --source was needed.
    assert not aws.names("dsql", "rds", "ec2", "acm")


@pytest.mark.parametrize("image", [
    f"{ME}.dkr.ecr.{REGION}.amazonaws.com/mysql-dsql-migrator:0.1.1",
    "public.ecr.aws/other/mysql-dsql-migrator:0.1.1",
])
def test_a_custom_image_is_kept_and_that_is_said(aws: FakeAws, image: str) -> None:
    _deployed(aws, ContainerImageUri=image)
    ask = Person(True)
    _deploy(aws, ask, set={"ContainerCpu": "2048"})
    assert aws.sent()["ContainerImageUri"] is ... and aws.sent()["ContainerCpu"] == "2048"
    assert f"its own image, {image}, which is kept" in ask.text


def test_a_checkout_older_than_the_stack_is_said(aws: FakeAws) -> None:
    _deployed(aws, ContainerImageUri=PUBLISHED.rpartition(":")[0] + ":99.0.0")
    ask = Person(True)
    _deploy(aws, ask)
    assert "This checkout is OLDER" in ask.text


def test_no_changes_is_a_success(aws: FakeAws) -> None:
    _deployed(aws)
    aws.change_status = ("FAILED", "The submitted information didn't contain changes. Submit "
                         "different information to create a change set.")
    ask = Person()
    assert not _deploy(aws, ask).created
    assert "No changes" in ask.text and aws.change_set is None and NAME in aws.stacks


def test_a_declined_update_leaves_the_stack(aws: FakeAws) -> None:
    _deployed(aws)
    with pytest.raises(Declined):
        _deploy(aws, Person(False))
    assert NAME in aws.stacks and aws.change_set is None
    assert "delete_stack" not in aws.names()


@pytest.mark.parametrize(
    ("change", "stops"),
    [
        (_change("Modify", "UserPool", "AWS::Cognito::UserPool", "True"), True),
        (_change("Remove", "UserPool", "AWS::Cognito::UserPool"), True),
        (_change("Modify", "LoadBalancer", "AWS::ElasticLoadBalancingV2::LoadBalancer",
                 "Conditional"), True),
        (_change("Modify", "AppHost", "AWS::EC2::Instance", "True"), True),
        (_change("Modify", "StateVolume", "AWS::EC2::Volume", "True"), True),
        (_change("Modify", "UserPool", "AWS::Cognito::UserPool", "False"), False),
        (_change("Modify", "TaskDefinition", "AWS::ECS::TaskDefinition", "True"), False),
    ],
)
def test_yes_stops_at_a_loss_of_state_or_address(aws: FakeAws, change: dict, stops: bool) -> None:
    _deployed(aws)
    aws.changes = [change]
    if not stops:
        _deploy(aws, _nobody(), **YES)
        return
    logical = change["ResourceChange"]["LogicalResourceId"]
    with pytest.raises(DeployError, match=f"because of --yes.*{logical}") as caught:
        _deploy(aws, _nobody(), **YES)
    assert caught.value.exit_code == 1
    assert "execute_change_set" not in aws.names() and aws.change_set is None
    # A person can decide for it.
    ask = Person(True)
    _deploy(aws, ask)
    assert any(w in ask.text for w in ("REPLACED", "REMOVED"))
    assert "execute_change_set" in aws.names()


@pytest.mark.parametrize(
    ("options", "text"),
    [
        ({"public": True, "certificate": CERT, "admin_email": "a@example.com"}, "AlbScheme cannot"),
        ({"set": {"AppPort": "9090"}}, "AppPort cannot change from 8080 to 9090"),
        ({"vpc_id": "vpc-2"}, "VpcId cannot change"),
        ({"allow_cidr": "0.0.0.0/0"}, "whole internet"),
    ],
)
def test_updates_that_cannot_work_are_refused(aws: FakeAws, options: dict, text: str) -> None:
    _deployed(aws)
    with pytest.raises(UsageError, match=text):
        _deploy(aws, Person(), **options)
    assert _changed_nothing(aws)


def test_turning_cognito_off_an_open_stack_is_refused(aws: FakeAws) -> None:
    _deployed(aws, AllowedIngressCidr="0.0.0.0/0", EnableCognitoAuth="true",
              AlbScheme="internet-facing", CognitoAdminEmail="a@example.com",
              CognitoDomainPrefix="mine")
    with pytest.raises(UsageError, match="whole internet"):
        _deploy(aws, Person(), set={"EnableCognitoAuth": "false"})
    with pytest.raises(UsageError, match="self-signed"):
        _deploy(aws, Person(), self_signed=True)
    _deploy(aws, Person(True))
    assert aws.sent()["CognitoDomainPrefix"] is ...


def test_an_update_with_the_first_deploys_inputs_changes_nothing(aws: FakeAws) -> None:
    result = _deploy(aws, Person(True), **PUBLIC, ai=True, set={"ContainerCpu": "1024",
                                                                "ContainerMemory": "2048"})
    stack = aws.stacks[NAME]
    stack["StackStatus"] = "CREATE_COMPLETE"
    before = {p["ParameterKey"]: p["ParameterValue"] for p in stack["Parameters"]}
    options = {k.replace("-", "_"): tuple(v) if isinstance(v, list) else v
               for k, v in result.inputs.items()}
    _deploy(aws, Person(True), **options)
    sent = {k: v for k, v in aws.sent().items() if v is not ...}
    assert sent == {k: before.get(k) for k in sent}


def test_an_update_keeps_a_source_group_that_is_still_attached(aws: FakeAws) -> None:
    _deployed(aws)
    _deploy(aws, Person(True), source="shop")
    assert aws.sent()["SourceDbSecurityGroupId"] == "sg-2"
    aws.instances["shop"]["DBSubnetGroup"] = {"VpcId": "vpc-7"}
    with pytest.raises(DeployError, match="cannot change its VPC"):
        _deploy(aws, Person(), source="shop")


def test_an_update_moves_the_source_between_a_group_and_a_range(aws: FakeAws) -> None:
    _deployed(aws)
    _deploy(aws, Person(True), source_cidr="10.9.0.0/24")
    assert aws.sent()["SourceDbCidr"] == "10.9.0.0/24"
    assert aws.sent()["SourceDbSecurityGroupId"] == ""  # the template prefers a group
    aws = FakeAws()
    _deployed(aws, SourceDbSecurityGroupId="", SourceDbCidr="10.9.0.0/24")
    _deploy(aws, Person(True), source="shop")
    assert aws.sent()["SourceDbSecurityGroupId"] == "sg-1" and aws.sent()["SourceDbCidr"] == ""


def test_what_an_update_does_to_the_source_that_connect_starts_with(aws: FakeAws) -> None:
    known = {"SourceDbHost": "old.example.com", "SourceDbEngine": "postgres"}
    for options, sent in (
        ({"ai": True}, {name: ... for name in known}),
        ({"source_port": 3308}, {name: ... for name in known}),
        ({"source": "shop"}, {"SourceDbHost": SHOP, "SourceDbEngine": "mysql"}),
        # Another source, which the tool cannot look up.
        ({"source_cidr": "10.9.0.0/24"}, dict.fromkeys(known, "")),
    ):
        aws = FakeAws()
        _deployed(aws, **known)
        _deploy(aws, Person(True), **options)
        assert {name: aws.sent()[name] for name in known} == sent, options
    # A stack of an earlier version has neither: the template's empty defaults.
    for options in ({"ai": True}, {"source_cidr": "10.9.0.0/24"}):
        aws, ask = FakeAws(), Person(True)
        _deployed(aws)
        _deploy(aws, ask, **options)
        assert not set(known) & set(aws.sent())
        assert "SourceDbHost = (empty)  (new in this version, the template's default)" in ask.text


def test_an_empty_value_clears_a_parameter(shell: FakeAws, capsys: pytest.CaptureFixture) -> None:
    for option in (["--domain", ""], ["--set", "AppDomainName="]):
        _deployed(shell, AppDomainName="old.example.com")
        assert main(["deploy", *option, "--yes"]) == 0
        assert shell.sent()["AppDomainName"] == ""
        assert f"App URL: https://{NAME}-alb" in capsys.readouterr().out
        shell.events.clear()
    _deployed(shell, SourceDbCidr="10.9.0.0/24")
    assert main(["deploy", "--set", "SourceDbCidr=", "--yes"]) == 0
    assert shell.sent()["SourceDbCidr"] == "" and shell.sent()["SourceDbSecurityGroupId"] is ...
    for option in (["--certificate", ""], ["--allow-cidr="], ["--subnets", ""], ["--source="]):
        assert main(["deploy", *option, "--yes"]) == 2
        assert "is empty" in capsys.readouterr().err


def test_cognito_can_be_turned_on_for_an_internal_stack(aws: FakeAws) -> None:
    _deployed(aws)
    for options in ({"admin_email": "a@example.com"}, {"allow_cidr": "0.0.0.0/0"}):
        with pytest.raises(UsageError, match="--set EnableCognitoAuth=true") as caught:
            _deploy(aws, Person(), **options)
        assert "--public" not in str(caught.value)  # its scheme cannot change
    ask = Person(True)
    _deploy(aws, ask, admin_email="a@example.com", set={"EnableCognitoAuth": "true"})
    assert "Sign in as a@example.com" in ask.text
    aws.stacks[NAME]["StackStatus"] = "UPDATE_COMPLETE"
    ask = Person(True)
    _deploy(aws, ask)
    assert "Sign in as" not in ask.text  # nothing was emailed this time


def test_ai_turns_on_bedrock_in_the_stacks_region(aws: FakeAws) -> None:
    _deploy(aws, Person(True), **FIRST, ai=True)
    assert aws.sent()["EnableAiAssist"] == "true" and aws.sent()["BedrockRegion"] == REGION


@pytest.mark.parametrize("name", ["public", "ai"])
def test_false_in_the_config_file_is_an_answer(
    shell: FakeAws, tmp_path: Path, capsys: pytest.CaptureFixture, name: str
) -> None:
    (tmp_path / "c.toml").write_text(f"{name} = false\n")
    _deployed(shell, AlbScheme="internet-facing", EnableAiAssist="true", EnableCognitoAuth="true",
              AllowedIngressCidr="0.0.0.0/0", CognitoAdminEmail="a@example.com",
              CognitoDomainPrefix="mine")
    code = main(["deploy", "--config", "c.toml", "--yes"])
    if name == "ai":
        assert code == 0 and shell.sent()["EnableAiAssist"] == "false"
        assert "BedrockRegion" not in shell.sent()
    else:
        assert code == 2 and _changed_nothing(shell)
        error = capsys.readouterr().err
        assert "c.toml public: AlbScheme cannot change from internet-facing to internal" in error
    # Not given, it is kept.
    assert main(["deploy", "--yes"]) == 0
    assert shell.sent()["AlbScheme"] is ... and shell.sent().get("EnableAiAssist") is ...


def test_false_in_the_config_file_for_a_first_deploy(shell: FakeAws, tmp_path: Path) -> None:
    (tmp_path / "c.toml").write_text("public = false\nai = false\n")
    assert main([*ARGS, "--config", "c.toml", "--yes"]) == 0
    assert shell.sent()["AlbScheme"] == "internal" and shell.sent()["EnableAiAssist"] == "false"
    shell.stacks.clear()
    shell.events.clear()
    assert main(["deploy", "--target", "ec2", *ARGS[1:5], "--config", "c.toml", "--yes"]) == 0
    assert "AlbScheme" not in shell.sent()
    (tmp_path / "c.toml").write_text(
        "public = false\nallow-cidr = '203.0.113.5/32'\n[set]\nAlbScheme = 'internet-facing'\n")
    assert main([*ARGS, "--config", "c.toml", "--yes"]) == 2
    (tmp_path / "c.toml").write_text("ai = false\n[set]\nEnableAiAssist = true\n")
    assert main([*ARGS, "--config", "c.toml", "--yes"]) == 2
    # The command line still wins over the file's false.
    assert cli.merge_options({"ai": True, "public": True}, {"ai": False, "public": False}).public
    request = cli.merge_options({"set": {"EnableCognitoAuth": "true"}}, {"public": False})
    assert request.public is False
    assert cli.merge_options(
        {"set": {"AlbScheme": "internet-facing"}}, {"public": False}).public is None


def test_a_self_signed_update_keeps_the_stacks_own_test_certificate(aws: FakeAws) -> None:
    aws.add_test_certificate(TEST_CERT, NOW + timedelta(days=9))
    aws.add_test_certificate(TEST_CERT + "-longer", NOW + timedelta(days=90))
    _deployed(aws, CertificateArn=TEST_CERT)
    _deploy(aws, Person(True), self_signed=True)
    assert aws.sent()["CertificateArn"] == TEST_CERT


def test_an_update_of_the_load_balancers_subnets_only(aws: FakeAws) -> None:
    _deployed(aws)
    aws.subnets += [_subnet("app-a", "a", "nat-a"), _subnet("app-b", "b", "nat-b")]
    _deploy(aws, Person(True), alb_subnets=("subnet-app-a", "subnet-app-b"))
    assert aws.sent()["AlbSubnetIds"] == "subnet-app-a,subnet-app-b"
    assert aws.sent()["ServiceSubnetIds"] is ... and aws.sent()["AssignPublicIp"] is ...


def test_an_update_of_the_subnets(aws: FakeAws) -> None:
    _deployed(aws)
    aws.subnets += [_subnet("app-a", "a", "nat-a"), _subnet("app-b", "b", "nat-b")]
    _deploy(aws, Person(True), subnets=("subnet-app-a", "subnet-app-b"))
    assert aws.sent()["ServiceSubnetIds"] == "subnet-app-a,subnet-app-b"
    assert aws.sent()["AlbSubnetIds"] is ...


def test_a_kept_value_the_new_template_refuses_is_named(aws: FakeAws) -> None:
    _deployed(aws, BedrockModelId="us.anthropic.old")
    with pytest.raises(UsageError, match="--set BedrockModelId="):
        _deploy(aws, Person())
    assert _changed_nothing(aws)


def test_another_stack_is_refused(aws: FakeAws) -> None:
    aws.add_stack(NAME, "CREATE_COMPLETE", {"VpcId": "vpc-1"})
    with pytest.raises(DeployError, match="not an app stack of this tool"):
        _deploy(aws, Person())
    _host(aws, NAME)
    with pytest.raises(UsageError, match="--target ec2"):
        _deploy(aws, Person())
    assert _changed_nothing(aws)


@pytest.mark.parametrize(
    ("status", "text"),
    [
        ("ROLLBACK_COMPLETE", "destroy --stack-name"), ("ROLLBACK_FAILED", "destroy --stack-name"),
        ("CREATE_FAILED", "destroy --stack-name"), ("DELETE_FAILED", "destroy --stack-name"),
        ("UPDATE_IN_PROGRESS", "(?s)status --stack-name.*cancel-update-stack --stack-name"),
        ("CREATE_IN_PROGRESS", "(?s)status --stack-name.*delete-stack --stack-name"),
        ("DELETE_IN_PROGRESS", "status --stack-name"),
        ("UPDATE_ROLLBACK_FAILED", "continue-update-rollback --stack-name"),
        ("UPDATE_FAILED", "rollback-stack --stack-name"),
    ],
)
def test_a_stack_that_cannot_be_updated_says_what_to_do(
    aws: FakeAws, status: str, text: str
) -> None:
    _deployed(aws, status=status)
    with pytest.raises(DeployError, match=text):
        _deploy(aws, _nobody(), **FIRST, **YES)
    assert _changed_nothing(aws)


def test_a_failed_first_deploy_is_deleted_after_a_yes_and_deployed_again(aws: FakeAws) -> None:
    failed = _deployed(aws, status="ROLLBACK_COMPLETE")["StackId"]
    ask = Person(True, True)
    assert _deploy(aws, ask, **FIRST).created
    assert ask.asked == [
        f"Delete the failed stack {NAME} and deploy again?", f"Apply this to {NAME}?"]
    names = aws.names()
    assert names.index("delete_stack") < names.index("create_change_set")
    assert aws.last("delete_stack") == {"StackName": failed}  # the ID, not the name
    assert aws.last("create_change_set")["ChangeSetType"] == "CREATE"
    assert ask.text.index(f"Done: {NAME} is deleted.") < ask.text.index("Creating the ECS")
    assert "state volume" not in ask.text


@pytest.mark.parametrize("why", ["no", "--yes", "no terminal", "--dry-run", "protected"])
def test_a_failed_first_deploy_is_never_deleted_without_a_yes(aws: FakeAws, why: str) -> None:
    stack = _deployed(aws, status="ROLLBACK_COMPLETE")
    stack["EnableTerminationProtection"] = why == "protected"
    ask = {"no": Person(False), "no terminal": _nobody()}.get(why, Person())
    options = {"--yes": YES, "no terminal": YES, "--dry-run": {"dry_run": True}}.get(why, {})
    with pytest.raises(DeployError, match=f"is ROLLBACK_COMPLETE. .*destroy --stack-name {NAME}"):
        _deploy(aws, ask, **FIRST, **options)
    assert _changed_nothing(aws)


def test_after_the_failed_stack_the_lists_are_asked_as_for_a_new_one(aws: FakeAws) -> None:
    _deployed(aws, status="ROLLBACK_COMPLETE")
    ask = Person(True, 0, True)
    assert _deploy(aws, ask, self_signed=True).created
    assert [question.splitlines()[0] for question in ask.asked] == [
        f"Delete the failed stack {NAME} and deploy again?",
        f"Which source database in {REGION}?", f"Apply this to {NAME}?"]


@pytest.mark.parametrize("state", ["CREATE_FAILED", "ROLLBACK_FAILED", "DELETE_FAILED",
                                   "ROLLBACK_IN_PROGRESS", "UPDATE_ROLLBACK_FAILED"])
def test_only_a_rolled_back_create_is_offered_for_deletion(aws: FakeAws, state: str) -> None:
    _deployed(aws, status=state)
    with pytest.raises(DeployError, match=f"is {state}"):
        _deploy(aws, Person(), **FIRST)  # a question without an answer fails the test
    assert _changed_nothing(aws)


def test_a_failed_deletion_of_the_failed_stack_ends_the_deploy(aws: FakeAws) -> None:
    _deployed(aws, status="ROLLBACK_COMPLETE")
    aws.outcome, aws.final = [("Sg", "DELETE_FAILED", "in use")], "DELETE_FAILED"
    with pytest.raises(DeployError, match="(?s)Sg .*in use.*is DELETE_FAILED"):
        _deploy(aws, Person(True), **FIRST)
    assert "create_change_set" not in aws.names()


@pytest.mark.parametrize("readable", [True, False])
def test_what_a_failed_host_leaves_is_said_before_its_deletion(
    aws: FakeAws, readable: bool
) -> None:
    stack = _host(aws)
    stack |= {"StackStatus": "ROLLBACK_COMPLETE", "_resources": [
        {"LogicalResourceId": "AppHost", "ResourceType": "AWS::EC2::Instance",
         "PhysicalResourceId": "i-1", "ResourceStatus": "DELETE_COMPLETE"},
        {"LogicalResourceId": "StateVolume", "ResourceType": "AWS::EC2::Volume",
         "PhysicalResourceId": "vol-1", "ResourceStatus": "DELETE_SKIPPED"}]}
    if not readable:
        aws.errors["cloudformation", "list_stack_resources"] = _error("AccessDenied")
    ask = Person(False)
    with pytest.raises(DeployError, match="ROLLBACK_COMPLETE"):
        _deploy(aws, ask, target="ec2", dsql=DSQL_ARN, source="shop")
    assert "bills until you delete it" in ask.text
    assert (f"aws ec2 delete-volume --volume-id vol-1 --region {REGION}" in ask.text) is readable


def test_a_first_deploy_stopped_with_delete_stack_says_so(aws: FakeAws) -> None:
    aws.final = "DELETE_COMPLETE"
    with pytest.raises(DeployError, match="(?s)stopped and deleted. .*run the same command") as err:
        _deploy(aws, Person(True), **FIRST)
    assert "rollback-stack" not in str(err.value)


def test_a_failed_update_says_the_stack_is_as_before(aws: FakeAws) -> None:
    _deployed(aws)
    aws.outcome, aws.final = [("X", "UPDATE_FAILED", "bad")], "UPDATE_ROLLBACK_COMPLETE"
    with pytest.raises(DeployError, match="(?s)X .*bad.*back to how it was"):
        _deploy(aws, Person(True))


def test_an_update_reads_only_its_own_events(aws: FakeAws) -> None:
    _deployed(aws)
    aws.event(NAME, "ROLLBACK_COMPLETE", "", stack=True)  # from an earlier operation
    _deploy(aws, Person(True))


# --- The single EC2 host ---------------------------------------------------------------------


HOST = "dsql-migration-toolkit-ec2"
FORWARD = f"  uv run {NAME} open --stack-name {HOST} --region {REGION}"


def _host(aws: FakeAws, name: str = HOST) -> dict:
    stack = aws.add_stack(name, "CREATE_COMPLETE", {
        "VpcId": "vpc-1", "HostSubnetId": "subnet-priv-a", "DsqlClusterArn": DSQL_ARN,
        "SourceDbSecurityGroupId": "sg-1", "SourceDbPort": "3307", "StateVolumeSizeGiB": "20",
        "SourceMode": "git", "SourceRepoUrl": "https://example.test/x.git",
        "SourceRepoRef": "main"})
    return stack


def test_an_ec2_host_deploy(aws: FakeAws) -> None:
    ask = Person(True)
    result = _deploy(aws, ask, target="ec2", dsql=DSQL_ARN, source="shop")
    assert aws.sent() == {
        "VpcId": "vpc-1", "HostSubnetId": "subnet-priv-a", "DsqlClusterArn": DSQL_ARN,
        "SourceDbSecurityGroupId": "sg-1", "SourceDbPort": "3307",
        "SourceDbHost": SHOP, "SourceDbEngine": "mysql"}
    assert aws.last("create_change_set")["StackName"] == HOST
    assert aws.last("put_object")["Key"].endswith("/cloudformation-ec2.yaml")
    assert aws.names("acm") == []
    assert "a few minutes" in ask.text
    assert result.inputs["target"] == "ec2" and result.inputs["subnets"] == ["subnet-priv-a"]


NEW_HOST = {"target": "ec2", "dsql": DSQL_ARN, "source": "shop"}
STOPPED_AT = "get the app source"  # the step in FAILED


def test_a_new_host_is_ready_when_it_says_so(aws: FakeAws) -> None:
    # FAILS WITHOUT THE FIX: "Done" came about 4 minutes before the app existed.
    aws.console = ["", *[BOOT] * 25, BOOT + READY]
    waits: list[float] = []
    ask = Person(True)
    request = DeployRequest(**NEW_HOST)
    assert app_deploy.deploy(
        request, session=aws, ask=ask, sleep=waits.append, now=lambda: NOW).created
    assert sum(waits) == 260  # seconds
    assert [line for line in ask.lines if "Still installing" in line] == [
        "  Still installing (2 minutes).", "  Still installing (4 minutes)."]
    done = ask.lines.index(f"Done: {HOST} is CREATE_COMPLETE, and the app is ready.")
    assert "takes a few minutes" in "\n".join(ask.lines[:done])
    assert "minutes" not in "\n".join(ask.lines[done:])


def test_a_failed_install_names_the_step_and_where_to_read_why(aws: FakeAws) -> None:
    aws.console = ["", BOOT + FAILED]
    ask = Person(True)
    with pytest.raises(DeployError) as caught:
        _deploy(aws, ask, **NEW_HOST, profile="work")
    tail = f"--region {REGION} --profile work"
    assert str(caught.value).splitlines() == [
        f"The stack {HOST} exists, but its host could not install the app. It stopped at the "
        f"step: {STOPPED_AT}.",
        f"To read why, open a shell on the host: aws ssm start-session --target i-1 {tail}",
        "and run there: sudo tail -n 40 /var/log/dsql-migrator-userdata.log",
        "A host installs the app at its first boot only. Fix the cause, delete the stack with: "
        f"uv run {NAME} destroy --stack-name {HOST} {tail} -- then deploy again."]
    assert caught.value.exit_code == 1 and "Done:" not in ask.text


@pytest.mark.parametrize(("console", "error", "text", "reads"), [
    (BOOT, None, "After 12 minutes the host has not said that the app is ready. To read why", 72),
    (BOOT, _error("UnauthorizedOperation"), "ec2:GetConsoleOutput was denied", 1),
    (BOOT, _error("UnsupportedOperation"), "Could not read the host's console", 5),
    (BOOT, KeyboardInterrupt(), "Stopped waiting. The host goes on installing the app", 1),
    (BOOT + READY, [_error("RequestLimitExceeded"), None], "and the app is ready.", 2),
])
def test_a_host_that_cannot_be_waited_for_is_still_deployed(
    aws: FakeAws, console: str, error: Any, text: str, reads: int
) -> None:
    aws.console = console
    if error:
        aws.errors["ec2", "get_console_output"] = error
    ask = Person(True)
    assert _deploy(aws, ask, **NEW_HOST).created
    assert text in ask.text and aws.names().count("get_console_output") == reads
    assert f"Done: {HOST} is CREATE_COMPLETE" in ask.text
    assert ("sudo journalctl -u dsql-migrator -n 40" in ask.text) is text.startswith("After")
    unknown = text.startswith(("ec2:", "Could not", "Stopped"))
    assert ("allow a few minutes before you connect" in ask.text) is unknown


def test_a_fork_needs_its_own_ref(aws: FakeAws) -> None:
    # FAILS WITHOUT THE FIX: the host asks the fork for a tag of the published repository.
    fork = {"SourceRepoUrl": "https://github.com/me/dsql-migration-toolkit.git"}
    with pytest.raises(UsageError, match="also needs --set SourceRepoRef=.*such as main"):
        _deploy(aws, Person(), **NEW_HOST, set=fork)
    assert _changed_nothing(aws)
    aws.console = READY
    _deploy(aws, Person(True), **NEW_HOST, set={**fork, "SourceRepoRef": "main"})
    assert aws.sent()["SourceRepoRef"] == "main"


def test_an_update_of_a_host_does_not_wait_for_its_first_boot(aws: FakeAws) -> None:
    _host(aws)
    aws.console = BOOT
    ask = Person(True)
    _deploy(aws, ask, target="ec2")
    assert "get_console_output" not in aws.names() and "installs the app, which" not in ask.text


def test_an_ec2_update_says_how_to_open_it_and_what_it_does_not_do(aws: FakeAws) -> None:
    _host(aws)
    ask = Person(True)
    _deploy(aws, ask, target="ec2")
    assert aws.sent()["SourceRepoRef"] is ...  # the template's newer default does not reach it
    assert FORWARD in ask.text and "first boot only" in ask.text
    assert "installs the app, which" not in ask.text
    aws.change_status = ("FAILED", "No updates are to be performed.")
    ask = Person()
    _deploy(aws, ask, target="ec2")
    assert "first boot only" in ask.text


@pytest.mark.parametrize("older", [True, False])
def test_an_update_of_a_host_that_reaches_kafka_itself_warns_about_cdc(
    aws: FakeAws, older: bool
) -> None:
    stack = _host(aws)
    if older:
        stack["Parameters"].append(
            {"ParameterKey": "MskEgressCidr", "ParameterValue": "0.0.0.0/0"}
        )
    ask = Person(True)
    _deploy(aws, ask, target="ec2")
    before = ask.text.split("Applying.")[0]
    assert ("this update takes away the access to Kafka" in before) is older
    assert "MskEgressCidr" not in aws.sent()
    if older:
        stack["Parameters"].append(
            {"ParameterKey": "MskEgressCidr", "ParameterValue": "0.0.0.0/0"}
        )
        done = aws.names().count("execute_change_set")
        with pytest.raises(DeployError, match="because of --yes.*the host's access to Kafka"):
            _deploy(aws, Person(), target="ec2", yes=True)
        assert aws.names().count("execute_change_set") == done


@pytest.mark.parametrize("older", [True, False])
def test_an_older_image_of_ones_own_cannot_do_cdc_with_this_template(
    aws: FakeAws, older: bool
) -> None:
    kept = "111122223333.dkr.ecr.us-east-1.amazonaws.com/tool:0.1.617"
    _deployed(aws, ContainerImageUri=kept, **({"MskEgressCidr": "0.0.0.0/0"} if older else {}))
    aws.changes = [_change("Modify", "Service", "AWS::ECS::Service")]
    ask = Person(True)
    _deploy(aws, ask)
    assert f"its own image, {kept}, which is kept" in ask.text
    assert ("cannot deploy CDC infrastructure with this template" in ask.text) is older


@pytest.mark.parametrize("yes", [False, True])
def test_an_update_that_replaces_the_host_is_refused(aws: FakeAws, yes: bool) -> None:
    # Tried on AWS: "vol-... is already attached to an instance", then a rollback.
    _host(aws)
    aws.changes = [_change("Modify", "AppHost", "AWS::EC2::Instance", "True")]
    ask = Person(True)
    with pytest.raises(DeployError, match="(?s)replaces the host.*another --stack-name"):
        _deploy(aws, ask, target="ec2", yes=yes)
    assert "execute_change_set" not in aws.names() and aws.change_set is None
    dry = Person()
    _deploy(aws, dry, target="ec2", dry_run=True)
    assert "WARNING: this update replaces the host" in dry.text


def test_an_update_that_may_replace_the_host_says_what_happens_then(aws: FakeAws) -> None:
    _host(aws)
    aws.changes = [_change("Modify", "AppHost", "AWS::EC2::Instance", "Conditional")]
    ask = Person(True)
    _deploy(aws, ask, target="ec2")
    before = ask.text.split("Applying.")[0]
    assert "WARNING: this update may replace the host" in before
    assert "fails and is rolled back" in before and "another --stack-name" in before
    assert "first boot only" in before and "installs the app, which" not in ask.text


def _detail(name: str, needs: str, by: str = "") -> dict:
    return {"Target": {"Attribute": "Properties", "Name": name, "RequiresRecreation": needs},
            **({"CausingEntity": by, "Evaluation": "Dynamic"} if by else {})}


def _host_update(*details: dict) -> list:
    host = _change("Modify", "AppHost", "AWS::EC2::Instance", "Conditional")
    attachment = _change("Modify", "StateVolumeAttachment", "AWS::EC2::VolumeAttachment",
                         "Conditional")
    for change, rows in ((host, details), (attachment, [_detail("InstanceId", "Always", "AppHost")])):
        change.get("ResourceChange", change)["Details"] = list(rows)
    return [host, attachment]


@pytest.mark.parametrize("name", ["InstanceType", "UserData"])
def test_an_update_that_only_restarts_the_host_is_applied(aws: FakeAws, name: str) -> None:
    # FAILS WITHOUT THE FIX: the guide's own example (--set InstanceType=...) warned that the
    # update may fail, and --yes refused it. On AWS the host restarted and kept its volume.
    _host(aws)
    aws.changes = _host_update(_detail(name, "Conditionally"), _detail("Tags", "Never"))
    ask = Person()
    _deploy(aws, ask, target="ec2", yes=True)
    assert "execute_change_set" in aws.names()
    assert "MAY BE REPLACED" not in ask.text and "may replace" not in ask.text
    assert "The update can restart the app" in ask.text


def test_a_new_tag_does_not_replace_the_host(aws: FakeAws) -> None:
    _host(aws)
    aws.changes = [
        _change("Modify", "HostSecurityGroup", "AWS::EC2::SecurityGroup", scope="Tags"),
        *_host_update(_detail("SecurityGroupIds", "Conditionally", "HostSecurityGroup.GroupId")),
    ]
    ask = Person()
    _deploy(aws, ask, target="ec2", tags={"team": "data"}, yes=True)
    assert "execute_change_set" in aws.names()
    assert "REPLACED" not in ask.text and "can restart" not in ask.text


@pytest.mark.parametrize("details", [
    (_detail("InstanceType", "Conditionally"), _detail("SecurityGroupIds", "Conditionally")),
    (_detail("InstanceType", "Conditionally"), _detail("ImageId", "Always")),
    (),
])
def test_any_other_cause_still_stops_the_update(aws: FakeAws, details: tuple) -> None:
    _host(aws)
    aws.changes = _host_update(*details)
    with pytest.raises(DeployError, match="would replace or remove AppHost"):
        _deploy(aws, Person(), target="ec2", yes=True)
    assert "execute_change_set" not in aws.names()


def test_a_missing_target_is_named_before_an_unknown_parameter(aws: FakeAws) -> None:
    _host(aws)
    with pytest.raises(UsageError, match="single EC2 host.*Add --target ec2"):
        _deploy(aws, _nobody(), stack_name=HOST, set={"InstanceType": "t3.xlarge"}, **YES)


def test_a_host_goes_only_where_its_instance_type_is_offered(aws: FakeAws) -> None:
    options = {"target": "ec2", "dsql": DSQL_ARN, "source": "shop"}
    aws.offered = ["b"]
    _deploy(aws, Person(True), **options)
    assert aws.sent()["HostSubnetId"] == "subnet-priv-b"
    with pytest.raises(UsageError, match="cannot run in subnet-priv-a.*t3.large is not offered"):
        _deploy(FakeAws._with(offered=["b"]), Person(), **options, subnets=("subnet-priv-a",))
    aws = FakeAws()
    aws.errors["ec2", "describe_instance_type_offerings"] = _error("UnauthorizedOperation")
    ask = Person(True)
    _deploy(aws, ask, **options)
    assert "offers t3.large is not checked" in ask.text


@pytest.mark.parametrize(
    ("options", "text"),
    [
        ({"certificate": CERT}, "--certificate: the single EC2 host has no load"),
        ({"public": True}, "--public"),
        ({"self_signed": True}, "--self-signed"),
        ({"subnets": ("subnet-priv-a", "subnet-priv-b")}, "takes one subnet"),
        ({"subnets": ("subnet-db-a",)}, "no way out"),
        ({"subnets": ("subnet-pub-a",), "set": {"AssignPublicIp": "DISABLED"}},
         "no way out to the internet .the subnet assigns no public IP.*AssignPublicIp is DISABLED"),
        ({"set": {"SourceMode": "s3"}}, "SourceS3Uri"),
        ({"stack_name": "a" * 54}, "at most 53"),
    ],
)
def test_ec2_usage_errors(aws: FakeAws, options: dict, text: str) -> None:
    with pytest.raises(UsageError, match=text):
        _deploy(aws, Person(), target="ec2", dsql=DSQL_ARN, source="shop", **options)
    assert _changed_nothing(aws)


ON_EC2 = {"target": "ec2", "dsql": DSQL_ARN, "source": "shop"}


def test_an_ec2_host_in_a_public_subnet_gets_a_public_ip(aws: FakeAws) -> None:
    # FAILS WITHOUT THE FIX: refused for "no outbound route", with the route in the message.
    aws.subnets = aws.subnets[:2]
    ask = Person(True)
    _deploy(aws, ask, **ON_EC2)
    assert aws.sent()["HostSubnetId"] == "subnet-pub-a"
    assert aws.sent()["AssignPublicIp"] == "ENABLED"
    assert "The host gets a public IP address (AssignPublicIp)" in ask.text
    assert "takes no inbound traffic" in ask.text
    # A subnet that gives one by itself comes first, and the host then asks for none.
    aws = FakeAws._with(subnets=FakeAws().subnets[:2])
    aws.subnets[1]["MapPublicIpOnLaunch"] = True
    ask = Person(True)
    _deploy(aws, ask, **ON_EC2)
    assert aws.sent()["HostSubnetId"] == "subnet-pub-b" and "takes no inbound" in ask.text
    assert "AssignPublicIp" not in aws.sent()
    # The operator's own no is kept.
    with pytest.raises(DeployError, match="outbound route"):
        _deploy(FakeAws._with(subnets=FakeAws().subnets[:2]), Person(), **ON_EC2,
                set={"AssignPublicIp": "DISABLED"})


def test_a_named_public_subnet_gives_the_ec2_host_a_public_ip(aws: FakeAws) -> None:
    ask = Person(True)
    result = _deploy(aws, ask, **ON_EC2, subnets=("subnet-pub-a",))
    assert aws.sent()["AssignPublicIp"] == "ENABLED"
    assert "The host gets a public IP address" in ask.text
    # The file of a first deploy names the subnet; given again, it leaves the address alone.
    aws = FakeAws()
    _host(aws)["Parameters"] += [
        {"ParameterKey": "HostSubnetId", "ParameterValue": "subnet-pub-a"},
        {"ParameterKey": "AssignPublicIp", "ParameterValue": "ENABLED"}]
    _deploy(aws, Person(True), target="ec2", subnets=tuple(result.inputs["subnets"]))
    assert aws.sent()["AssignPublicIp"] is ... and aws.sent()["HostSubnetId"] == "subnet-pub-a"


def test_an_update_gives_no_ec2_host_a_public_ip(aws: FakeAws) -> None:
    _host(aws)  # deployed before the parameter existed
    ask = Person(True)
    _deploy(aws, ask, target="ec2")
    assert "AssignPublicIp" not in aws.sent()  # so the template's default applies
    assert "AssignPublicIp = DISABLED  (new in this version" in ask.text
    with pytest.raises(UsageError, match="AssignPublicIp is DISABLED"):
        _deploy(aws, Person(), target="ec2", subnets=("subnet-pub-a",))


def test_an_ec2_host_goes_to_a_public_subnet_only_after_a_yes(aws: FakeAws) -> None:
    for subnet in aws.subnets[2:4]:
        subnet["AvailableIpAddressCount"] = 5
    with pytest.raises(UsageError, match="(?s)only 5 free addresses.*the host a public IP"):
        _deploy(aws, _nobody(), **ON_EC2, **YES)
    with pytest.raises(Declined):
        _deploy(aws, Person(False), **ON_EC2)
    assert _changed_nothing(aws)
    ask = Person(True, True)
    _deploy(aws, ask, **ON_EC2)
    assert ask.asked[0].startswith("Run the host in a public subnet, with a public IP address")
    assert aws.sent()["AssignPublicIp"] == "ENABLED"


def test_a_load_balancer_without_two_zones_points_at_session_manager(aws: FakeAws) -> None:
    hint = "deploy without a load balancer (--access session-manager"
    everything = aws.subnets
    for subnets, options, told in (
        (everything[2:3], {}, True),  # one private subnet
        (everything[:1], {}, True),  # one public subnet
        (everything[4:], {}, False),  # none with a way out
        (everything, {"subnets": ("subnet-priv-a",)}, True),
        (everything[2:3], {**PUBLIC}, False),  # only a load balancer is on the internet
    ):
        with pytest.raises(DeployError, match="(?s)two (different )?Availability Zones") as caught:
            _deploy(FakeAws._with(subnets=subnets), Person(), **{**FIRST, **options})
        assert (hint in str(caught.value)) is told, str(caught.value)


# --- Session Manager or a load balancer ------------------------------------------------------


NEW = {"dsql": DSQL_ARN, "source": "shop"}  # nothing that asks for a load balancer
OPEN = f"  uv run {NAME} open --stack-name {NAME} --region {REGION}"
_REMOVED = _change("Remove", "LoadBalancer", "AWS::ElasticLoadBalancingV2::LoadBalancer")


def _opened_by_session_manager(aws: FakeAws, **more: str) -> dict:
    return _deployed(aws, **{
        "AppAccess": "session-manager", "CertificateArn": "", "AllowedIngressCidr": "10.0.0.0/8",
        **more})


def test_a_new_app_has_no_load_balancer(aws: FakeAws) -> None:
    ask = Person(True)
    result = _deploy(aws, ask, **NEW)
    assert aws.sent() == {
        "AppAccess": "session-manager", "VpcId": "vpc-1", "DsqlClusterArn": DSQL_ARN,
        "ServiceSubnetIds": "subnet-priv-a,subnet-priv-b", "AssignPublicIp": "DISABLED",
        # The template asks for a list of subnets and uses none of them.
        "AlbSubnetIds": "subnet-priv-a,subnet-priv-b",
        "SourceDbSecurityGroupId": "sg-1", "SourceDbPort": "3307", "SourceDbHost": SHOP,
        "SourceDbEngine": "mysql",
    }
    assert ask.asked == [f"Apply this to {NAME}?"] and not aws.names("acm")
    assert "AppAccess = session-manager  (a new stack's default; the other is" in ask.text
    assert "--allow-cidr" not in ask.text and "App URL" not in ask.text
    assert OPEN in ask.text.splitlines()
    assert result.can_open
    assert result.inputs["access"] == "session-manager"
    assert not {"certificate", "allow-cidr", "alb-subnets"} & set(result.inputs)


@pytest.mark.parametrize(("options", "why"), [
    ({"certificate": CERT}, "--certificate was given"),
    ({"self_signed": True}, "--self-signed was given"),
    ({"certificate": CERT, "domain": "app.example.com"}, "--certificate, --domain were given"),
    ({"self_signed": True, "allow_cidr": "10.0.0.0/8"}, "--self-signed, --allow-cidr were given"),
    ({"self_signed": True, "alb_subnets": ("subnet-priv-a", "subnet-priv-b")},
     "--self-signed, --alb-subnets were given"),
    ({"certificate": CERT, "public": True, "admin_email": "a@example.com"},
     "--certificate, --public, --admin-email were given"),
    ({"allow_cidr": "10.0.0.0/8", "self_signed": True, "set": {"AlbScheme": "internal"}},
     "--self-signed, --allow-cidr, --set AlbScheme were given"),
    ({"self_signed": True, "admin_email": "a@example.com", "set": {"EnableCognitoAuth": "true"}},
     "--self-signed, --admin-email, --set EnableCognitoAuth were given"),
])
def test_an_option_of_a_load_balancer_asks_for_one(
    aws: FakeAws, options: dict, why: str
) -> None:
    ask = Person(True)
    result = _deploy(aws, ask, **NEW, **options)
    assert aws.sent()["AppAccess"] == "load-balancer" and aws.sent()["CertificateArn"]
    assert f"AppAccess = load-balancer  (because {why})" in ask.text
    assert "App URL: https://" in ask.text and OPEN not in ask.text
    assert not result.can_open and result.inputs["access"] == "load-balancer"
    # With --access it is said twice the same way, or contradicted.
    _deploy(FakeAws(), Person(True), **NEW, **BALANCER, **options)
    other = FakeAws()
    with pytest.raises(UsageError, match="only a load balancer has this") as caught:
        _deploy(other, Person(), **NEW, **SESSION, **options)
    assert why.rpartition(" w")[0] in str(caught.value) and _changed_nothing(other)


@pytest.mark.parametrize("options", [
    {"public": False}, {"set": {"EnableCognitoAuth": "false"}}, {"certificate": None}, SESSION,
])
def test_an_option_that_asks_for_no_load_balancer_gives_none(aws: FakeAws, options: dict) -> None:
    _deploy(aws, Person(True), **NEW, **options)
    assert aws.sent()["AppAccess"] == "session-manager" and "AlbScheme" not in aws.sent()


def test_a_wrong_way_to_open_it_is_refused(aws: FakeAws) -> None:
    with pytest.raises(UsageError, match="'vpn' is not session-manager or load-balancer"):
        _deploy(aws, Person(), **NEW, access="vpn")
    with pytest.raises(UsageError, match="at most 28"):  # it may be given a load balancer later
        _deploy(aws, Person(), **NEW, stack_name="a" * 29)
    assert _changed_nothing(aws)


def test_without_a_load_balancer_one_subnet_is_enough(aws: FakeAws) -> None:
    _deploy(aws, Person(True), **NEW, subnets=("subnet-priv-b",))
    assert aws.sent()["ServiceSubnetIds"] == aws.sent()["AlbSubnetIds"] == "subnet-priv-b"
    one = FakeAws._with(subnets=aws.subnets[2:3])
    _deploy(one, Person(True), **NEW)
    assert one.sent()["ServiceSubnetIds"] == "subnet-priv-a"
    public, ask = FakeAws._with(subnets=aws.subnets[:1]), Person(True)
    _deploy(public, ask, **NEW)
    assert public.sent()["AssignPublicIp"] == "ENABLED"
    assert "Its security group takes no inbound traffic." in ask.text
    with pytest.raises(DeployError, match="outbound route"):
        _deploy(FakeAws._with(subnets=aws.subnets[4:]), Person(), **NEW)


def test_a_missing_plugin_is_said_before_the_question(aws: FakeAws) -> None:
    def said(of: FakeAws, which: Any = lambda _: None, **options: Any) -> bool:
        ask = Person(True)
        _deploy(of, ask, which=which, **options)
        return "needs the program session-manager-plugin" in ask.text.split("Applying.")[0]

    assert said(aws, **NEW)
    assert not said(FakeAws(), which=lambda name: f"/bin/{name}", **NEW)
    assert not said(FakeAws(), **FIRST)
    assert said(FakeAws(), **NEW_HOST)
    _opened_by_session_manager(old := FakeAws())
    assert not said(old)  # whoever updates it has opened it before
    _deployed(old := FakeAws())
    assert said(old, **SESSION) and not said(old)
    assert app_deploy.how_to_install_plugin("darwin").endswith(
        "brew install --cask session-manager-plugin")
    assert "https://docs.aws.amazon.com/" in app_deploy.how_to_install_plugin("linux")


def test_an_update_keeps_how_the_app_is_opened(aws: FakeAws) -> None:
    _opened_by_session_manager(aws)
    ask = Person(True)
    assert not _deploy(aws, ask, set={"ContainerCpu": "2048"}).can_open
    assert aws.sent()["AppAccess"] is ... and aws.sent()["AlbSubnetIds"] is ...
    assert OPEN in ask.text and "App URL" not in ask.text
    with pytest.raises(UsageError, match="--allow-cidr: the stack .* has no load balancer.*"
                                         "add --access load-balancer"):
        _deploy(aws, Person(), allow_cidr="10.0.0.0/8")
    _deploy(aws, Person(True), subnets=("subnet-priv-b",))
    assert aws.sent()["ServiceSubnetIds"] == aws.sent()["AlbSubnetIds"] == "subnet-priv-b"
    # A stack from before the parameter has a load balancer, and keeps it.
    old, ask = FakeAws(), Person(True)
    _deployed(old)
    _deploy(old, ask, allow_cidr="10.0.0.0/8", **BALANCER)
    sent = {k: v for k, v in old.sent().items() if v is not ...}
    assert sent == {"AppAccess": "load-balancer", "AllowedIngressCidr": "10.0.0.0/8"}
    assert "App URL" in ask.text and "changes how the app is opened" not in ask.text
    assert "a new address" not in ask.text


NEW_SESSION = "Note: The app gets a new address, and a browser starts a new session there. Finish"


def test_an_update_can_take_the_load_balancer_away(aws: FakeAws) -> None:
    _deployed(aws, AlbSubnetIds="subnet-pub-a,subnet-pub-b", AlbScheme="internet-facing",
              AllowedIngressCidr="0.0.0.0/0", EnableCognitoAuth="true",
              CognitoAdminEmail="a@example.com", CognitoDomainPrefix="mine")
    aws.changes = [_REMOVED]
    with pytest.raises(DeployError, match="because of --yes.*the app's address"):
        _deploy(aws, _nobody(), **SESSION, **YES)
    assert "execute_change_set" not in aws.names()
    ask = Person(True)
    _deploy(aws, ask, **SESSION)
    sent = {k: v for k, v in aws.sent().items() if v is not ...}
    assert sent == {  # nothing that opened it to the internet is there for a later one
        "AppAccess": "session-manager", "AlbSubnetIds": "subnet-priv-a,subnet-priv-b",
        "AlbScheme": "internal", "AllowedIngressCidr": "10.0.0.0/8", "CertificateArn": "",
        "EnableCognitoAuth": "false", "CognitoAdminEmail": "", "CognitoDomainPrefix": ""}
    before = ask.text.split("Applying.")[0]
    assert "This removes the load balancer: its address stops working" in before
    assert "WARNING: this replaces or removes LoadBalancer (the app's address)." in before
    assert 'set access = "session-manager" there too, and take out' in before
    assert before.count(NEW_SESSION) == 1
    assert OPEN in ask.text
    with pytest.raises(UsageError, match="only a load balancer has this"):
        _deploy(aws, Person(), **SESSION, certificate=CERT)


def test_an_update_can_give_the_app_a_load_balancer(aws: FakeAws) -> None:
    _opened_by_session_manager(aws)
    with pytest.raises(UsageError, match="needs an HTTPS certificate"):
        _deploy(aws, _nobody(), **BALANCER, **YES)
    assert _changed_nothing(aws)
    ask = Person(True, True)
    _deploy(aws, ask, **BALANCER)
    sent = {k: v for k, v in aws.sent().items() if v is not ...}
    assert sent == {
        "AppAccess": "load-balancer", "CertificateArn": TEST_CERT,
        "AlbSubnetIds": "subnet-priv-a,subnet-priv-b", "AllowedIngressCidr": "172.31.0.0/16"}
    assert "self-signed TEST certificate" in ask.asked[0] and "App URL" in ask.text
    assert 'set access = "load-balancer" there too.' in ask.text
    assert ask.text.split("Applying.")[0].count(NEW_SESSION) == 1


def test_a_new_load_balancer_of_a_deployed_app_gets_what_it_needs(aws: FakeAws) -> None:
    # One task subnet was enough before. The scheme and the port are free: nothing has them yet.
    _opened_by_session_manager(aws, ServiceSubnetIds="subnet-priv-a", AlbSubnetIds="subnet-priv-a")
    _deploy(aws, Person(True), **BALANCER, certificate=CERT, allow_cidr="203.0.113.7/32",
            set={"AlbScheme": "internet-facing", "AppPort": "9090"})
    sent = {k: v for k, v in aws.sent().items() if v is not ...}
    assert sent["ServiceSubnetIds"] == "subnet-priv-a,subnet-priv-b"
    assert sent["AlbSubnetIds"] == "subnet-pub-a,subnet-pub-b"
    assert sent["AllowedIngressCidr"] == "203.0.113.7/32" and sent["AppPort"] == "9090"
    _opened_by_session_manager(again := FakeAws())
    with pytest.raises(UsageError, match="needs --allow-cidr"):
        _deploy(again, Person(), **BALANCER, certificate=CERT,
                set={"AlbScheme": "internet-facing"})
    with pytest.raises(UsageError, match="VpcId cannot change"):
        _deploy(again, Person(), vpc_id="vpc-2", source_cidr="10.0.0.0/8", source_port=1)


@pytest.mark.parametrize(("name", "options", "why"), [
    ("dsql-migration-toolkit-production", {}, "33 characters are too many"),
    ("internal-orders", {}, "cannot start with internal-"),
    ("Orders", {"public": True, "admin_email": "a@example.com"}, "needs it in lower case"),
])
def test_a_stack_whose_name_a_load_balancer_cannot_have(
    aws: FakeAws, name: str, options: dict, why: str
) -> None:
    # Made in the Console, where any name works without one. AWS refused it after minutes.
    _opened_by_session_manager(aws)
    aws.stacks[name] = {**aws.stacks.pop(NAME), "StackName": name}
    with pytest.raises(UsageError, match=f"{name} cannot get a load balancer.*{why}"):
        _deploy(aws, Person(), stack_name=name, **BALANCER, certificate=CERT, **options)
    assert _changed_nothing(aws)
    _deploy(aws, Person(True), stack_name=name)  # what it has goes on working


def test_taking_the_load_balancer_away_says_what_cut_off_subnets_need(aws: FakeAws) -> None:
    said = "The app can then be opened only if the VPC has a VPC endpoint for Session Manager"
    _deployed(aws, ServiceSubnetIds="subnet-priv-a,subnet-db-a", 
              ContainerImageUri=f"{ME}.dkr.ecr.{REGION}.amazonaws.com/copy:1")
    _deploy(aws, ask := Person(True), **SESSION)
    (note,) = [line for line in ask.text.split("Applying.")[0].splitlines() if said in line]
    assert "subnet-db-a" in note and "subnet-priv-a" not in note
    for stack, change in (({}, {}), ({"ServiceSubnetIds": "subnet-db-a"}, {
            "errors": {("ec2", "describe_route_tables"): _error("UnauthorizedOperation")}})):
        _deployed(other := FakeAws._with(**change), **stack)
        _deploy(other, ask := Person(True), **SESSION)
        assert said not in ask.text and other.sent()["AppAccess"] == "session-manager"


def test_what_only_a_load_balancer_has_is_not_listed_without_one(aws: FakeAws) -> None:
    _deploy(aws, ask := Person(True), **NEW)
    values = ask.text.split("Values:")[1].split("Changes")[0]
    for name in app_deploy.LOAD_BALANCER_PARAMETERS:
        assert f"  {name} = " not in values, name
    assert "  AppAccess = session-manager" in values
    _deploy(FakeAws(), ask := Person(True), **NEW, **BALANCER, certificate=CERT)
    assert "  AlbScheme = internal" in ask.text and "  AllowedIngressCidr = " in ask.text


def test_the_way_to_open_it_means_nothing_to_an_ec2_host(aws: FakeAws) -> None:
    with pytest.raises(UsageError, match="^--access load-balancer: the single EC2 host has no"):
        _deploy(aws, Person(), **NEW_HOST, **BALANCER)
    result = _deploy(aws, Person(True), **NEW_HOST, **SESSION)
    assert "AppAccess" not in aws.sent() and "access" not in result.inputs
    assert result.can_open
    silent = FakeAws._with(console=BOOT)  # it never says that the app is ready
    assert not _deploy(silent, Person(True), **NEW_HOST).can_open


@pytest.mark.parametrize("first", [NEW, FIRST])
def test_the_inputs_of_either_way_change_nothing_on_an_update(aws: FakeAws, first: dict) -> None:
    result = _deploy(aws, Person(True), **first)
    stack = aws.stacks[NAME]
    stack["StackStatus"] = "CREATE_COMPLETE"
    before = {p["ParameterKey"]: p["ParameterValue"] for p in stack["Parameters"]}
    options = {k.replace("-", "_"): tuple(v) if isinstance(v, list) else v
               for k, v in result.inputs.items()}
    _deploy(aws, Person(True), **options)
    assert {k: v for k, v in aws.sent().items() if v is not ... and v != before.get(k)} == {}


@pytest.mark.parametrize(("task", "said"), [
    (_running(), "App: running (1 of 1 task), and it answers its health check."),
    (_running(healthStatus="UNHEALTHY"), "App: running (1 of 1 task). It does not answer its "
     "health check, so ECS replaces it."),
    (_running(healthStatus="UNKNOWN"), "App: running (1 of 1 task). It has not answered its "
     "health check yet: it is starting."),
    (_error("AccessDeniedException"), "App: running (1 of 1 task). Whether it answers its health "
     "check could not be read."),
])
def test_status_without_a_load_balancer_asks_the_task(
    aws: FakeAws, task: Any, said: str
) -> None:
    _opened_by_session_manager(aws)
    if isinstance(task, dict):
        # While a deployment has two, the one that runs counts.
        aws.running = [_running("f" * 32, lastStatus="PENDING", healthStatus="UNKNOWN"), task]
    else:
        aws.errors["ecs", "describe_tasks"] = task
    text = _status(aws, profile="work")
    assert _app(text)[0] == said and f"{OPEN} --profile work" in text.splitlines()
    assert "App URL" not in text and "describe_target_health" not in aws.names()


# --- Aurora DSQL through a VPC endpoint ------------------------------------------------------


def _endpoint(names: bool = True, state: str = "available", number: int = 1) -> dict:
    return {"VpcEndpointId": f"vpce-{number}", "State": state, "PrivateDnsEnabled": names}


def test_a_vpc_endpoint_of_the_cluster_gives_the_app_its_host_name(aws: FakeAws) -> None:
    aws.endpoints = [_endpoint(state="deleting"), _endpoint(False, number=2), _endpoint(number=3)]
    ask = Person(True)
    _deploy(aws, ask, **NEW)
    assert aws.sent()["DsqlEndpoint"] == PRIVATE_HOST
    assert (f"DsqlEndpoint = {PRIVATE_HOST}  (Aurora DSQL through the VPC endpoint vpce-3)"
            in ask.text)
    # An update that leaves the network and the cluster alone does not look.
    _deployed(old := FakeAws._with(endpoints=[_endpoint()]))
    _deploy(old, Person(True), allow_cidr="10.0.0.0/8")
    assert "DsqlEndpoint" not in old.sent() and not old.names("dsql")
    _deploy(old, Person(True), subnets=("subnet-priv-a", "subnet-priv-b"))
    assert old.sent()["DsqlEndpoint"] == PRIVATE_HOST
    old.dsql[OTHER] = {}
    _deploy(old, Person(True), dsql=OTHER)
    assert old.sent()["DsqlEndpoint"] == PRIVATE_HOST.replace(CLUSTER, OTHER)


def test_a_vpc_endpoint_without_private_names_is_only_said(aws: FakeAws) -> None:
    aws.endpoints = [_endpoint(False)]
    ask = Person(True)
    _deploy(aws, ask, **NEW)
    assert "DsqlEndpoint" not in aws.sent()
    (note,) = [line for line in ask.lines if "vpce-1" in line]
    assert "turn on private DNS names" in note and f"--set DsqlEndpoint={PRIVATE_HOST}" in note


@pytest.mark.parametrize("change", [
    {"endpoints": []},
    {"endpoints": [_endpoint(state="pendingAcceptance")]},
    {"errors": {("dsql", "get_vpc_endpoint_service_name"): _error("AccessDeniedException")}},
    {"errors": {("ec2", "describe_vpc_endpoints"): _error("UnauthorizedOperation")}},
    {"errors": {("dsql", "get_vpc_endpoint_service_name"): ConnectionError("reset")}},
    {"dsql_get_vpc_endpoint_service_name": lambda identifier: {"serviceName": DSQL_SERVICE}},
    {"dsql_get_vpc_endpoint_service_name": lambda identifier: {
        "serviceName": DSQL_SERVICE, "clusterVpcEndpoint": "not.a.cluster"}},
])
def test_without_a_usable_vpc_endpoint_the_public_name_stays(aws: FakeAws, change: dict) -> None:
    vars(aws).update({"endpoints": [_endpoint()], **change})
    ask = Person(True)
    _deploy(aws, ask, **NEW)
    assert "DsqlEndpoint" not in aws.sent() and "DsqlEndpoint" not in ask.text
    assert "private DNS" not in ask.text


def test_a_host_name_that_was_given_is_not_looked_up(aws: FakeAws) -> None:
    aws.endpoints = [_endpoint()]
    mine = f"{CLUSTER}.dsql-mine.{REGION}.on.aws"
    _deploy(aws, Person(True), **NEW, set={"DsqlEndpoint": mine})
    assert aws.sent()["DsqlEndpoint"] == mine and "describe_vpc_endpoints" not in aws.names()
    with pytest.raises(UsageError, match="DsqlEndpoint"):
        _deploy(FakeAws(), Person(), **NEW, set={"DsqlEndpoint": "vpce-1.example.com"})
    # One of another cluster, as a file from before --dsql was changed has it: the app ignores it.
    _deployed(old := FakeAws())
    old.dsql[OTHER] = {}
    with pytest.raises(UsageError, match=f"{CLUSTER}.dsql-mine.* is not a host name of the "
                                         f"cluster {OTHER}"):
        _deploy(old, Person(), set={"DsqlEndpoint": mine}, dsql=OTHER)
    theirs = mine.replace(CLUSTER, OTHER)
    with pytest.raises(UsageError, match=f"is not a host name of the cluster {CLUSTER}"):
        _deploy(old, Person(), set={"DsqlEndpoint": theirs})
    assert _changed_nothing(old)
    _deploy(host := FakeAws._with(endpoints=[_endpoint()]), Person(True), **NEW_HOST)
    assert "get_vpc_endpoint_service_name" not in host.names()


# --- status and destroy ----------------------------------------------------------------------


def _status(
    aws: FakeAws, name: Optional[str] = None, profile: Optional[str] = None,
    now: datetime = NOW + timedelta(days=1),
) -> str:
    ask = _nobody()
    app_deploy.status(
        session=aws, ask=ask, stack_name=name, region=None, profile=profile, now=lambda: now)
    return ask.text


def _app(text: str) -> list[str]:
    """What ``status`` says of the app, between the version and how to open it."""
    lines = text.splitlines()
    version = next(i for i, line in enumerate(lines) if line.startswith(("Image", "App source")))
    return [line for line in lines[version + 1:] if "URL" not in line and "internal" not in line]


def test_status(aws: FakeAws) -> None:
    _deployed(aws)
    text = _status(aws)
    assert "State: CREATE_COMPLETE" in text and f"Image: {PUBLISHED}" in text
    assert f"App URL: https://{NAME}-alb.example.test" in text
    _host(aws)
    text = _status(aws, HOST)
    assert FORWARD in text and "https://example.test/x.git main" in text
    aws.stacks[NAME]["StackStatus"] = "ROLLBACK_COMPLETE"
    assert "destroy --stack-name" in _status(aws)
    assert {name.split("_")[0] for name in aws.names()} == {"describe", "list", "get"}


def test_status_of_a_wrong_name(aws: FakeAws) -> None:
    with pytest.raises(DeployError, match=f"No stack .* is {HOST}.* is named mysql-dsql-migrator"):
        _status(aws)
    aws.add_stack(NAME, "CREATE_COMPLETE", {})
    with pytest.raises(DeployError, match="not an app stack"):
        _status(aws)


def test_status_of_a_healthy_app_is_one_line_and_its_log(aws: FakeAws) -> None:
    _deployed(aws)
    aws.stopped = [_task(1, 1, "Scaling activity initiated by (deployment x)"),
                   _task(2, 2, "Task failed ELB health checks")]
    log = f"Log: aws logs tail {LOGS} --since 1h --region {REGION}"
    assert _app(_status(aws)) == [
        "App: running (1 of 1 task), and the load balancer sees it healthy.", log]
    assert f"{log} --profile work" in _status(aws, profile="work").splitlines()


@pytest.mark.parametrize(("tasks", "targets", "stopped", "lines"), [
    ((0, 1), [], 1, ["App: NOT running (0 of 1 task).", "  Its last task that failed: boom 1"]),
    ((0, 1), [], 0, ["App: NOT running (0 of 1 task)."]),
    ((1, 1), [{"State": "draining"}, {"State": "unhealthy", "Description": "codes: [502]"}], 1,
     ["App: running (1 of 1 task). The load balancer does not see it healthy: unhealthy "
      "(codes: [502]).", "  Its last task that failed: boom 1"]),
    ((1, 1), [], 0,
     ["App: running (1 of 1 task). The load balancer has no task to send requests to yet."]),
    # Healthy at this moment, but its tasks keep stopping.
    ((1, 1), [{"State": "healthy"}], 2,
     ["App: running (1 of 1 task), and the load balancer sees it healthy.",
      "  Its last task that failed (2 stopped in about the last hour): boom 2"]),
])
def test_status_says_why_the_app_does_not_run(
    aws: FakeAws, tasks: tuple, targets: list, stopped: int, lines: list
) -> None:
    _deployed(aws)
    aws.tasks, aws.targets = tasks, targets
    aws.stopped = [_task(n, n, f"boom {n}") for n in range(1, stopped + 1)]
    assert _app(_status(aws))[:-1] == lines


def test_status_during_a_deploy_shows_the_task_and_how_to_stop(aws: FakeAws) -> None:
    _deployed(aws, status="CREATE_IN_PROGRESS")
    aws.tasks, aws.stopped = (0, 1), [_task(1, 1, "boom")]
    text = _status(aws)
    assert "App: NOT running" in text and "that failed: boom" in text
    assert "aws cloudformation delete-stack" in text
    # The service is not made yet: its row has no physical ID.
    aws.stacks[NAME]["_resources"] = [
        {"LogicalResourceId": "Service", "ResourceType": "AWS::ECS::Service"}]
    assert "App:" not in _status(aws)


@pytest.mark.parametrize(("service", "operation", "text"), [
    ("cloudformation", "list_stack_resources", "App: whether it runs is not known."),
    ("ecs", "describe_services", "App: whether it runs is not known."),
    ("elbv2", "describe_target_health", "Whether the load balancer sees it healthy could not"),
    ("ecs", "list_tasks", "Why its last task stopped could not be read"),
])
def test_status_goes_on_without_what_it_may_not_read(
    aws: FakeAws, service: str, operation: str, text: str
) -> None:
    _deployed(aws)
    aws.errors[service, operation] = _error("AccessDeniedException")
    aws.tasks = (0, 1) if operation == "list_tasks" else (1, 1)
    said = _status(aws)
    assert text in said and "App URL: https://" in said


@pytest.mark.parametrize(("console", "first"), [
    (BOOT + READY, "App: ready. It answered after the host's last start."),
    (BOOT + READY + BOOT, "App: starting. The host restarted, and the app has not answered since."),
    (BOOT + READY + BOOT + READY, "App: ready. It answered after the host's last start."),
    (BOOT + FAILED, f"App: NOT installed. The host stopped at the step: {STOPPED_AT}."),
    # It installs at the first boot only: a restart does not help.
    (BOOT + FAILED + BOOT, f"App: NOT installed. The host stopped at the step: {STOPPED_AT}."),
])
def test_status_of_a_host_is_what_it_says_on_its_console(
    aws: FakeAws, console: str, first: str
) -> None:
    _host(aws)
    aws.console = console
    text = _status(aws, HOST, profile="work")
    assert _app(text)[0] == first and FORWARD in text
    shell = f"aws ssm start-session --target i-1 --region {REGION} --profile work"
    assert (shell in text and "sudo tail -n 40 /var/log/dsql-migrator-userdata.log" in text) is (
        "NOT installed" in first)


@pytest.mark.parametrize("console", ["", BOOT, None])
def test_status_of_a_host_that_says_nothing(aws: FakeAws, console: Any) -> None:
    host = _host(aws)
    aws.console = console
    # FAILS WITHOUT THE FIX: this is a new host of the version before, which never says anything.
    assert "App:" not in _status(aws, HOST, now=NOW + timedelta(minutes=3))
    host["Parameters"].append({"ParameterKey": "AssignPublicIp", "ParameterValue": "DISABLED"})
    installing = "App: the host is still installing it. That takes a few minutes."
    assert installing in _status(aws, HOST, now=NOW + timedelta(minutes=3))
    # An older template's host never says anything, also not after an update of its stack.
    assert "App:" not in _status(aws, HOST, now=NOW + timedelta(minutes=30))
    updated = {**APP_RESOURCES["ec2"][0], "ResourceStatus": "UPDATE_COMPLETE"}
    aws.stacks[HOST]["_resources"] = [updated]
    assert "App:" not in _status(aws, HOST, now=NOW + timedelta(minutes=3))


def test_status_of_a_stopped_host_does_not_say_it_is_ready(aws: FakeAws) -> None:
    _host(aws)
    aws.power = "stopped"
    assert ("App: NOT running. The host i-1 is stopped. To start it: aws ec2 start-instances "
            f"--instance-ids i-1 --region {REGION}") in _status(aws, HOST)
    aws.errors["ec2", "describe_instances"] = _error("UnauthorizedOperation")
    assert "App: ready. It answered after the host's last start." in _status(aws, HOST)
    aws.errors["ec2", "get_console_output"] = _error("UnauthorizedOperation")
    text = _status(aws, HOST)
    assert "App: whether it runs is not known." in text and "ec2:GetConsoleOutput" in text
    assert FORWARD in text


@pytest.mark.parametrize("power", ["shutting-down", "terminated"])
def test_status_of_a_host_that_is_gone(aws: FakeAws, power: str) -> None:
    # FAILS WITHOUT THE FIX: EC2 still has its console, which ends in "ready".
    _host(aws)
    aws.power = power
    text = _status(aws, HOST)
    assert (f"App: gone. The host i-1 is {power}. Delete the stack with: uv run {NAME} destroy "
            f"--stack-name {HOST} --region {REGION} -- then deploy again.") in text
    assert "ready" not in text


# --- Finding the stack -----------------------------------------------------------------------


def _two_apps(aws: FakeAws) -> None:
    aws.add_stack("someone-elses", "CREATE_COMPLETE", {"VpcId": "vpc-1"})
    _deployed(aws, "app-one")
    _host(aws, "app-two")["StackStatus"] = "UPDATE_ROLLBACK_COMPLETE"


def test_status_without_a_name_shows_the_only_app_stack(aws: FakeAws) -> None:
    aws.add_stack("someone-elses", "CREATE_COMPLETE", {"VpcId": "vpc-1"})
    _host(aws)
    text = _status(aws)
    assert f"No stack {NAME} in {REGION}. This is the tool's only app stack there:" in text
    assert f"Stack: {HOST} in {REGION} (single EC2 host app stack)" in text and FORWARD in text
    # A name that was typed is never replaced by another stack.
    with pytest.raises(DeployError, match=f"(?s)No stack mine .*- {HOST} .*status --stack-name"):
        _status(aws, "mine")


@pytest.mark.parametrize("verb", ["status", "destroy", "deploy"])
def test_a_stack_not_found_names_every_app_stack_with_its_command(
    aws: FakeAws, verb: str
) -> None:
    _two_apps(aws)
    run = {"status": lambda: _status(aws), "destroy": lambda: _destroy(aws, Person()),
           "deploy": lambda: _deploy(aws, _nobody(), **YES)}[verb]
    with pytest.raises(DeployError) as caught:
        run()
    lines = str(caught.value).splitlines()
    assert lines[0] == f"No stack {NAME} in {REGION}. This tool's app stacks there:"
    base = f"uv run {NAME} {verb} --stack-name"
    target = " --target ec2" if verb == "deploy" else ""
    assert lines[1:3] == [
        f"  - app-one (ECS Fargate app stack, CREATE_COMPLETE): {base} app-one --region {REGION}",
        "  - app-two (single EC2 host app stack, UPDATE_ROLLBACK_COMPLETE): "
        f"{base} app-two --region {REGION}{target}"]
    assert caught.value.exit_code == (2 if verb == "deploy" else 1)
    assert _changed_nothing(aws)


def test_destroy_never_picks_the_only_app_stack(aws: FakeAws) -> None:
    _host(aws)
    with pytest.raises(DeployError, match=f"- {HOST} .*destroy --stack-name {HOST}"):
        _destroy(aws, _nobody(), yes=True)
    assert "delete_stack" not in aws.names()


def test_without_the_right_to_list_stacks_the_answer_is_the_plain_one(aws: FakeAws) -> None:
    _two_apps(aws)
    gone = _error("ValidationError", "DescribeStacks", "Stack with id x does not exist")
    for run, text in (
        (lambda: _status(aws), "Check --stack-name, --region"),
        (lambda: _destroy(aws, Person()), "Check --stack-name, --region"),
        (lambda: _deploy(aws, _nobody(), **YES), "first deploy needs --dsql"),
    ):
        aws.errors["cloudformation", "describe_stacks"] = [gone, _error("AccessDenied")]
        with pytest.raises(DeployError, match=text) as caught:
            run()
        assert "app-one" not in str(caught.value)


def test_a_new_app_next_to_others_is_still_chosen_from_the_lists(aws: FakeAws) -> None:
    _two_apps(aws)
    ask = Person(0, True)
    assert _deploy(aws, ask, self_signed=True).created
    assert [question.splitlines()[0] for question in ask.asked] == [
        f"Which source database in {REGION}?", f"Apply this to {NAME}?"]
    there = f"No stack {NAME} in {REGION}. This tool's app stacks there:\n  - app-one ("
    assert ask.text.startswith(there)
    assert ask.text.count("--stack-name app-one") == 1  # not said again before the question
    assert "To update one of them, stop here and run its command. For a new app:" in ask.text
    assert "(To update an existing stack, stop here" not in ask.text


def test_a_second_app_in_the_region_is_said_before_the_question(aws: FakeAws) -> None:
    _deployed(aws, "app-one")
    _deployed(aws, "undone", status="ROLLBACK_COMPLETE")
    ask = Person(False)
    with pytest.raises(Declined):
        _deploy(aws, ask, **FIRST)
    assert ask.asked == [f"Apply this to {NAME}?"]
    note = ask.text[ask.text.index("Note: this tool already has an app"):]
    assert f"uv run {NAME} deploy --stack-name app-one --region {REGION}" in note
    assert "undone" not in note  # nothing to update there
    # Neither an update nor the first app of a region says it.
    for stacks in (["app-one", NAME], []):
        aws = FakeAws()
        for name in stacks:
            _deployed(aws, name)
        ask = Person(True)
        _deploy(aws, ask, **({} if stacks else FIRST))
        assert "already has an app" not in ask.text


def _destroy(aws: FakeAws, ask: Person, name: Optional[str] = None, yes: bool = False) -> None:
    app_deploy.destroy(
        session=aws, ask=ask, stack_name=name, region=None, yes=yes, sleep=lambda _: None)


def test_destroy_shows_what_goes_and_stays_then_deletes_that_stack_only(aws: FakeAws) -> None:
    stack = _deployed(aws)
    stack["_resources"] = [
        {"LogicalResourceId": "Cluster", "ResourceType": "AWS::ECS::Cluster"},
        {"LogicalResourceId": "Gone", "ResourceType": "X", "ResourceStatus": "DELETE_COMPLETE"}]
    aws.buckets.add(f"mysql-dsql-migrator-plugins-{ME}-{REGION}-an")
    ask = Person(NAME)
    _destroy(aws, ask)
    deleted, kept = ask.text.split("Kept:")
    assert "Deleted (1 resources)" in deleted and "Cluster (AWS::ECS::Cluster)" in deleted
    assert "Gone" not in deleted
    assert f"plugins-{ME}-{REGION}-an" in kept and CERT in kept and "all data in it" in kept
    # The Full Load makes the slot, also when no CDC infrastructure was ever deployed.
    assert "PostgreSQL" in kept and "replication slot" in kept and "Start over" in kept
    assert [kw for _, op, kw in aws.calls if op == "delete_stack"] == [
        {"StackName": stack["StackId"]}]
    assert not {"delete_certificate", "delete_bucket", "delete_object"} & set(aws.names())


def test_destroy_keeps_the_hosts_state_volume(aws: FakeAws) -> None:
    _host(aws)["_resources"] = [
        {"LogicalResourceId": "StateVolume", "ResourceType": "AWS::EC2::Volume",
         "PhysicalResourceId": "vol-1"}]
    ask = _nobody()
    _destroy(aws, ask, HOST, yes=True)
    deleted, kept = ask.text.split("Kept:")
    assert "the state volume vol-1" in kept and "StateVolume" not in deleted
    assert "Deleted (0 resources)" in ask.text


@pytest.mark.parametrize("answer", ["", "yes", NAME.upper()])
def test_destroy_needs_the_name_typed(aws: FakeAws, answer: str) -> None:
    _deployed(aws)
    with pytest.raises(Declined) as caught:
        _destroy(aws, Person(answer))
    assert caught.value.exit_code == 1 and "delete_stack" not in aws.names()


@pytest.mark.parametrize("name", ["dsql-cdc-stack", "mysql-dsql-cdc-old"])
def test_destroy_refuses_while_cdc_infrastructure_exists(aws: FakeAws, name: str) -> None:
    _deployed(aws)
    aws.add_stack(name, "DELETE_FAILED", {})
    with pytest.raises(DeployError, match=f"{name}.*Delete all CDC infrastructure"):
        _destroy(aws, _nobody(), yes=True)
    assert "delete_stack" not in aws.names()
    aws.stacks[name]["StackStatus"] = "DELETE_COMPLETE"
    _destroy(aws, _nobody(), yes=True)


def test_destroy_of_a_rolled_back_stack_does_not_point_at_another_apps_cdc(aws: FakeAws) -> None:
    _deployed(aws, status="ROLLBACK_COMPLETE")
    aws.add_stack("dsql-cdc-other", "CREATE_COMPLETE", {})
    with pytest.raises(DeployError, match=f"delete-stack --stack-name {NAME}") as caught:
        _destroy(aws, _nobody(), yes=True)
    assert "leave it alone" in str(caught.value)
    assert "Delete all CDC" not in str(caught.value) and "delete_stack" not in aws.names()


def test_destroy_of_a_change_set_never_applied_says_so(aws: FakeAws) -> None:
    for parameters in ({}, {"DsqlClusterArn": "x"}):
        aws.add_stack(NAME, "REVIEW_IN_PROGRESS", parameters)
        with pytest.raises(DeployError, match="never applied.*aws cloudformation delete-stack"):
            _destroy(aws, _nobody(), yes=True)


@pytest.mark.parametrize("error", [ConnectionError("reset"), KeyboardInterrupt()])
def test_an_unanswered_delete_says_it_is_not_known(aws: FakeAws, error: BaseException) -> None:
    _deployed(aws)
    aws.errors["cloudformation", "delete_stack"] = error
    with pytest.raises(DeployError, match="not known whether the delete started"):
        _destroy(aws, _nobody(), yes=True)


def test_destroy_stops_when_it_cannot_tell(aws: FakeAws) -> None:
    _deployed(aws)
    with pytest.raises(UsageError, match="Add --yes"):
        _destroy(aws, _nobody())
    aws.errors["cloudformation", "list_stacks"] = _error("AccessDenied")
    with pytest.raises(DeployError, match="no CDC infrastructure is left"):
        _destroy(aws, _nobody(), yes=True)
    aws.errors.clear()
    aws.stacks[NAME]["EnableTerminationProtection"] = True
    with pytest.raises(DeployError, match="termination protection"):
        _destroy(aws, _nobody(), yes=True)
    aws.stacks[NAME] |= {"EnableTerminationProtection": False, "StackStatus": "DELETE_IN_PROGRESS"}
    with pytest.raises(DeployError, match="is DELETE_IN_PROGRESS"):
        _destroy(aws, _nobody(), yes=True)
    aws.add_stack(NAME, "CREATE_COMPLETE", {"VpcId": "vpc-1"})
    with pytest.raises(DeployError, match="not an app stack"):
        _destroy(aws, _nobody(), yes=True)
    assert "delete_stack" not in aws.names()


def test_a_failed_destroy_names_the_cause(aws: FakeAws) -> None:
    _deployed(aws, status="ROLLBACK_COMPLETE")
    aws.outcome, aws.final = [("Sg", "DELETE_FAILED", "in use")], "DELETE_FAILED"
    with pytest.raises(DeployError, match="(?s)Sg .*in use.*destroy --stack-name"):
        _destroy(aws, _nobody(), yes=True)


# --- The command line and the config file ----------------------------------------------------


class _Tty:
    def isatty(self) -> bool:
        return False


@pytest.fixture
def shell(aws: FakeAws, monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> FakeAws:
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr(cli, "_session", lambda profile: aws)
    monkeypatch.setattr(app_deploy.time, "sleep", lambda _: None)
    monkeypatch.setattr(sys, "stdin", _Tty())
    return aws


ARGS = ["deploy", "--dsql", DSQL_ARN, "--source", "shop", "--certificate", CERT]


def test_exit_codes(shell: FakeAws, capsys: pytest.CaptureFixture) -> None:
    assert main([*ARGS, "--dry-run"]) == 0
    assert main(ARGS) == 2
    assert "Add --yes" in capsys.readouterr().err
    assert main([*ARGS[:3], "--yes"]) == 2
    shell.cluster_status = "DELETING"
    assert main([*ARGS, "--yes"]) == 1
    assert main(["status"]) == 1
    assert main(["destroy", "--yes"]) == 1
    shell.cluster_status = "ACTIVE"
    assert main([*ARGS, "--yes"]) == 0


def test_yes_on_a_terminal_asks_nothing(shell: FakeAws, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(_Tty, "isatty", lambda self: True)
    monkeypatch.setattr("builtins.input", lambda text: pytest.fail(f"asked: {text}"))
    assert cli.Terminal().interactive
    _two_kinds(shell)
    assert main([*ARGS, "--yes"]) == 2  # it would have asked which subnets
    del shell.subnets[-2:]
    assert main([*ARGS, "--yes"]) == 0
    _deployed(shell)
    assert main(["destroy", "--yes"]) == 0


def test_ctrl_c_exits_1(shell: FakeAws, capsys: pytest.CaptureFixture) -> None:
    shell.errors["dsql", "get_cluster"] = KeyboardInterrupt()
    assert main([*ARGS, "--yes"]) == 1
    assert "nothing was applied" in capsys.readouterr().err


def test_the_profile_reaches_the_session(
    shell: FakeAws, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    seen: list[Optional[str]] = []
    monkeypatch.setattr(cli, "_session", lambda profile: seen.append(profile) or shell)
    (tmp_path / "c.toml").write_text("profile = 'file'\n")
    main([*ARGS, "--profile", "p", "--dry-run"])
    main([*ARGS, "--config", "c.toml", "--dry-run"])
    main(["status", "--profile", "p"])
    main(["destroy", "--profile", "p", "--yes"])
    assert seen == ["p", "file", "p", "p"]


def test_an_error_in_the_files_set_table_names_the_file(
    shell: FakeAws, tmp_path: Path, capsys: pytest.CaptureFixture
) -> None:
    (tmp_path / "c.toml").write_text("[set]\nNope = 1\n")
    assert main([*ARGS, "--config", "c.toml", "--yes"]) == 2
    assert "c.toml [set]: cloudformation.yaml has no parameter Nope" in capsys.readouterr().err


def test_a_first_deploy_writes_deploy_toml_once(
    shell: FakeAws, tmp_path: Path, capsys: pytest.CaptureFixture
) -> None:
    assert main([*ARGS, "--dry-run"]) == 0
    path = tmp_path / "deploy.toml"
    assert not path.exists()
    assert main([*ARGS, "--set", "ContainerCpu=256", "--yes"]) == 0
    assert f"uv run {NAME} deploy --config deploy.toml" in capsys.readouterr().out
    assert f"uv run {NAME} deploy --config deploy.toml" in path.read_text()
    config = cli.read_config(str(path))
    assert config["dsql"] == DSQL_ARN and config["source"] == "shop"
    assert config["set"] == {"ContainerCpu": "256"} and config["allow-cidr"] == "172.31.0.0/16"
    # It is not read by itself, and never written over.
    path.write_text("dsql = 'mine'\n")
    shell.stacks.clear()
    shell.events.clear()
    assert main([*ARGS, "--yes"]) == 0
    assert path.read_text() == "dsql = 'mine'\n"


def test_deploy_toml_holds_every_input_of_a_public_deploy(shell: FakeAws, tmp_path: Path) -> None:
    assert main([*ARGS, "--public", "--admin-email", "admin@example.com", "--domain",
                 "app.example.com", "--profile", "work", "--ai", "--yes"]) == 0
    assert cli.read_config(str(tmp_path / "deploy.toml")) == {
        "target": "fargate", "stack-name": NAME, "region": REGION, "profile": "work",
        "dsql": DSQL_ARN, "source": "shop", "access": "load-balancer", "certificate": CERT,
        "public": True,
        "admin-email": "admin@example.com", "domain": "app.example.com",
        "allow-cidr": "0.0.0.0/0", "subnets": ["subnet-priv-a", "subnet-priv-b"],
        "alb-subnets": ["subnet-pub-a", "subnet-pub-b"], "ai": True}


def test_no_file_is_written_with_config(shell: FakeAws, tmp_path: Path) -> None:
    (tmp_path / "my.toml").write_text(
        f'dsql = "{DSQL_ARN}"\nsource = "shop"\ncertificate = "{CERT}"\n'
        'subnets = "subnet-priv-a,subnet-priv-b"\n[set]\nEnableActivityLogCloudWatch = true\n')
    assert main(["deploy", "--config", "my.toml", "--yes"]) == 0
    assert not (tmp_path / "deploy.toml").exists()
    assert shell.sent()["EnableActivityLogCloudWatch"] == "true"


def _from_file(tmp_path: Path, text: str) -> None:
    (tmp_path / "deploy.toml").write_text(text)


def test_the_first_deploys_file_says_which_stack_is_meant(
    shell: FakeAws, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture
) -> None:
    seen: list[Optional[str]] = []
    monkeypatch.setattr(cli, "_session", lambda profile: seen.append(profile) or shell)
    shell.region_name = "us-west-2"  # FakeAws.client asserts the file's region
    assert main(["deploy", "--target", "ec2", *ARGS[1:5], "--stack-name", "mine", "--profile",
                 "work", "--yes"]) == 0
    shell.stacks["mine"] = {**_host(shell, "mine")}
    shell.events.clear()
    seen.clear()
    capsys.readouterr()
    said = f"From ./deploy.toml: the stack mine in {REGION}, profile work. For another one, give"
    assert main(["status"]) == 0
    assert said in capsys.readouterr().out and seen == ["work"]
    monkeypatch.setattr(_Tty, "isatty", lambda self: True)
    monkeypatch.setattr("builtins.input", lambda text: "y")
    assert main(["deploy"]) == 0
    out = capsys.readouterr().out
    assert said in out and seen == ["work"] * 2
    assert f"Its other inputs are read only with: uv run {NAME} deploy --config deploy.toml" in out
    assert shell.sent()["SourceDbSecurityGroupId"] is ...  # only which stack, not its values
    monkeypatch.setattr("builtins.input", lambda text: "")
    assert main(["destroy"]) == 1
    out, err = capsys.readouterr()
    assert said in out and "Deleting the single EC2 host app stack mine" in out
    assert "nothing was deleted" in err


@pytest.mark.parametrize(("text", "usual", "stops"), [
    ("stack-name = 'mine'\nregion = '{0}'\n", REGION, f"--stack-name mine --region {REGION}"),
    ("stack-name = 'mine'\n", REGION, f"--stack-name mine --region {REGION}"),
    ("target = 'ec2'\nregion = '{0}'\n", REGION, f"--stack-name {HOST} --region {REGION}"),
    ("region = '{0}'\n", "us-west-2", f"--stack-name {NAME} --region {REGION}"),
    ("region = '{0}'\n", REGION, ""),
    ("region = '{0}'\n", None, ""),  # no other region is known, so no other stack is either
])
def test_deploy_yes_stops_when_the_file_means_another_stack(
    shell: FakeAws, tmp_path: Path, capsys: pytest.CaptureFixture, text: str,
    usual: Optional[str], stops: str,
) -> None:
    # FAILS WITHOUT THE FIX: it updated the file's stack, and nobody was asked.
    _from_file(tmp_path, text.format(REGION))
    _deployed(shell)
    shell.region_name = usual
    assert main(["deploy", "--yes"]) == (2 if stops else 0)
    err = capsys.readouterr().err
    assert (f"With --yes, say which one to update, such as: {stops}\n" in err) is bool(stops)
    assert ("create_change_set" in shell.names()) is not bool(stops)


@pytest.mark.parametrize("variable", ["AWS_REGION", "AWS_DEFAULT_REGION"])
@pytest.mark.parametrize("command", [["status"], ["deploy"], ["destroy"]])
def test_an_exported_region_beats_the_files(
    shell: FakeAws, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture, command: list[str], variable: str,
) -> None:
    # FAILS WITHOUT THE FIX: the stack of the same name in the file's region was deleted.
    monkeypatch.setenv(variable, REGION)
    _from_file(tmp_path, f"stack-name = '{NAME}'\nregion = 'us-west-2'\n")
    _deployed(shell)
    monkeypatch.setattr(_Tty, "isatty", lambda self: True)
    monkeypatch.setattr("builtins.input", lambda text: NAME if command == ["destroy"] else "y")
    assert main(command) == 0  # FakeAws.client asserts REGION
    out = capsys.readouterr().out
    assert (f"./deploy.toml is not used: it is about the stack {NAME} in us-west-2, and "
            f"AWS_REGION is {REGION}.") in out
    _from_file(tmp_path, f"stack-name = '{NAME}'\nregion = '{REGION}'\n")
    if command == ["status"]:  # the same region: the file is used
        assert main(command) == 0
        assert "From ./deploy.toml:" in capsys.readouterr().out


@pytest.mark.parametrize("command", [
    ["status", "--stack-name", "x"], ["status", "--region", REGION], ["destroy", "--yes"],
    ["deploy", "--yes", "--target", "ec2"], ["deploy", "--yes", "--stack-name", "x"],
    ["deploy", "--yes", "--region", REGION], [*ARGS, "--dry-run"],
    ["deploy", "--yes", "--source", "shop"],
])
def test_the_file_is_not_used_when_the_command_says_what_it_means(
    shell: FakeAws, tmp_path: Path, capsys: pytest.CaptureFixture, command: list[str]
) -> None:
    _from_file(tmp_path, f"stack-name = 'mine'\nregion = '{REGION}'\n")
    main(command)
    out, err = capsys.readouterr()
    assert "deploy.toml" not in out + err and "mine" not in out + err


def test_the_profile_of_the_command_line_beats_the_files(
    shell: FakeAws, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture
) -> None:
    seen: list[Optional[str]] = []
    monkeypatch.setattr(cli, "_session", lambda profile: seen.append(profile) or shell)
    _from_file(tmp_path, "target = 'ec2'\nprofile = 'file'\nregion = 'eu-west-1'\n")
    _host(shell)
    said = f"the stack {HOST} in {REGION}, profile"  # no stack-name: the default of its target
    assert main(["status", "--profile", "p"]) == 0
    assert f"{said} p." in capsys.readouterr().out
    monkeypatch.setenv("AWS_PROFILE", "exported")
    assert main(["status"]) == 0
    assert f"{said} exported." in capsys.readouterr().out
    assert main(["status", "--profile", "p"]) == 0
    assert seen == ["p", "exported", "p"]


@pytest.mark.parametrize("text", ["app = 'another program'\n", "not toml", "source = 'shop'\n"])
def test_a_file_that_names_no_stack_does_not_stop_status(
    shell: FakeAws, tmp_path: Path, capsys: pytest.CaptureFixture, text: str
) -> None:
    _from_file(tmp_path, text)
    _deployed(shell)
    assert main(["status"]) == 0
    out = capsys.readouterr().out
    assert f"Stack: {NAME} in {REGION}" in out
    assert ("./deploy.toml is not used: deploy.toml" in out) is ("source" not in text)


def test_deploy_toml_is_git_ignored() -> None:
    assert "/deploy.toml" in (DEPLOY.parent / ".gitignore").read_text().splitlines()


@pytest.mark.parametrize(
    ("text", "error"),
    [
        ("nope = 1", "unknown option nope"), ("yes = true", "unknown option yes"),
        ("public = 1", "public has to be true or false"), ("source-port = true", "a number"),
        ("target = 'x'", "fargate or ec2"), ("set = 1", "set is a table"), ("x", "not valid TOML"),
        ("subnets = [1]", "a list of subnet IDs"), ("domain = '\xff'", "has to be UTF-8"),
    ],
)
def test_config_errors(tmp_path: Path, text: str, error: str) -> None:
    path = tmp_path / "c.toml"
    path.write_bytes(text.encode("latin-1"))
    with pytest.raises(UsageError, match=error):
        cli.read_config(str(path))
    with pytest.raises(UsageError, match="No such file"):
        cli.read_config(str(tmp_path / "missing.toml"))


def test_the_command_line_beats_the_config_file() -> None:
    config = {"vpc-id": "vpc-9", "source-cidr": "10.0.0.0/8", "source-port": 1,
              "certificate": CERT, "public": True, "region": "r1", "domain": "a.example.com",
              "set": {"ContainerCpu": "512", "AppPort": "1"}}
    request = cli.merge_options(
        {"source": "shop", "self-signed": True, "domain": "b.example.com",
         "set": {"ContainerCpu": "1024", "AlbScheme": "internal"}}, config, "c.toml")
    assert (request.source, request.vpc_id, request.source_cidr, request.source_port) == (
        "shop", None, None, None)
    assert request.self_signed and request.certificate is None and not request.public
    assert request.domain == "b.example.com" and request.region == "r1"
    assert request.set == {"ContainerCpu": "1024", "AppPort": "1", "AlbScheme": "internal"}
    assert request.origin("region") == "c.toml region" and request.origin("domain") == "--domain"
    assert request.origins["set.AppPort"] == "c.toml [set]"


def test_the_command_line_decides_how_the_app_is_opened() -> None:
    balanced = {"access": "load-balancer", "certificate": CERT, "allow-cidr": "10.0.0.0/8",
                "alb-subnets": ["a", "b"], "public": True, "subnets": ["c"],
                "set": {"EnableCognitoAuth": "true", "ContainerCpu": "512"}}
    request = cli.merge_options({"access": "session-manager"}, balanced, "c.toml")
    assert request.access == "session-manager" and request.subnets == ("c",)
    assert not (request.certificate or request.allow_cidr or request.alb_subnets or request.public)
    assert request.set == {"ContainerCpu": "512"}
    app_deploy.check_request(request)
    for given in ({"certificate": CERT}, {"set": {"AlbScheme": "internet-facing"}}):
        assert cli.merge_options(given, {"access": "session-manager"}).access is None
        assert cli.merge_options(given, {"access": "load-balancer"}).access == "load-balancer"
    assert cli.merge_options({"set": {"ContainerCpu": "1"}}, {"access": "session-manager"}).access
    assert cli.merge_options({"set": {"AppAccess": "load-balancer"}}, {}).access == "load-balancer"
    # An older deploy.toml has no access, and what only a load balancer has.
    del balanced["access"]
    assert cli.merge_options({}, balanced).access is None
    with pytest.raises(UsageError, match="c.toml certificate: only a load balancer.*c.toml access"):
        app_deploy.check_request(cli.merge_options(
            {}, {"access": "session-manager", "certificate": CERT}, "c.toml"))


def _with_a_terminal(monkeypatch: pytest.MonkeyPatch, *answers: Any) -> list[str]:
    """A terminal that gives ``answers``; the questions it was asked."""
    asked: list[str] = []
    left = list(answers)

    def answer(question: str) -> str:
        asked.append(question)
        given = left.pop(0)
        if isinstance(given, BaseException):
            raise given
        return given

    monkeypatch.setattr(_Tty, "isatty", lambda self: True)
    monkeypatch.setattr("builtins.input", answer)
    monkeypatch.setattr(cli.shutil, "which", lambda name: f"/bin/{name}")
    return asked


SHORT = ARGS[:5]  # no option of a load balancer


@pytest.mark.parametrize(
    ("answer", "opens"), [("y", True), ("", False), (KeyboardInterrupt(), False)])
@pytest.mark.parametrize("config", [False, True])
def test_a_new_app_can_be_opened_at_once(
    shell: FakeAws, monkeypatch: pytest.MonkeyPatch, tmp_path: Path, answer: Any, opens: bool,
    config: bool,
) -> None:
    opened: list[dict] = []

    def open_app(**options: Any) -> None:
        assert config or (tmp_path / "deploy.toml").exists()
        opened.append(options)

    monkeypatch.setattr(cli.app_open, "open_app", open_app)
    (tmp_path / "my.toml").write_text("")
    asked = _with_a_terminal(monkeypatch, "y", answer)
    more = ["--config", "my.toml"] if config else []
    assert main([*SHORT, *more, "--profile", "work"]) == 0
    assert "Open the app now?" in asked[1]
    assert [(o["stack_name"], o["region"], o["profile"]) for o in opened] == (
        [(NAME, REGION, "work")] if opens else [])


def test_an_app_that_does_not_open_is_deployed(
    shell: FakeAws, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture
) -> None:
    def refuse(**_: Any) -> None:
        raise DeployError("no session")

    monkeypatch.setattr(cli.app_open, "open_app", refuse)
    _with_a_terminal(monkeypatch, "y", "y")
    assert main(SHORT) == 0
    assert "The app is deployed, but it was not opened: no session" in capsys.readouterr().out


@pytest.mark.parametrize("why", ["--yes", "load balancer", "no plugin", "dry run", "update"])
def test_the_question_to_open_it_needs_someone_and_something_to_open(
    shell: FakeAws, monkeypatch: pytest.MonkeyPatch, why: str
) -> None:
    monkeypatch.setattr(cli.app_open, "open_app", lambda **_: pytest.fail("opened"))
    asked = _with_a_terminal(monkeypatch, "y")
    args = {"--yes": [*SHORT, "--yes"], "load balancer": ARGS, "dry run": [*SHORT, "--dry-run"],
            "update": ["deploy"]}.get(why, SHORT)
    if why == "no plugin":
        monkeypatch.setattr(cli.shutil, "which", lambda name: None)
    if why == "update":
        _opened_by_session_manager(shell)
    assert main(args) == 0
    assert not [q for q in asked if "Open the app" in q]


def test_deploy_toml_of_an_app_without_a_load_balancer(shell: FakeAws, tmp_path: Path) -> None:
    assert main([*SHORT, "--yes"]) == 0
    assert cli.read_config(str(tmp_path / "deploy.toml")) == {
        "target": "fargate", "stack-name": NAME, "region": REGION, "dsql": DSQL_ARN,
        "source": "shop", "access": "session-manager",
        "subnets": ["subnet-priv-a", "subnet-priv-b"]}
    shell.stacks[NAME]["StackStatus"] = "CREATE_COMPLETE"
    assert main(["deploy", "--config", "deploy.toml", "--yes"]) == 0


def test_open_takes_the_stack_from_the_command_line_or_the_file(
    shell: FakeAws, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    opened: list[dict] = []
    monkeypatch.setattr(cli.app_open, "open_app", lambda **options: opened.append(options))
    _from_file(tmp_path, f'stack-name = "mine"\nregion = "{REGION}"\nprofile = "work"\n')
    before = signal.getsignal(signal.SIGTERM)
    assert main(["open"]) == 0
    assert main(["open", "--stack-name", "other", "--port", "9000", "--no-browser"]) == 0
    for options in opened:
        assert options.pop("session") is shell and isinstance(options.pop("ask"), cli.Terminal)
    assert opened == [
        {"stack_name": "mine", "region": REGION, "profile": "work", "port": None, "browser": True},
        {"stack_name": "other", "region": None, "profile": None, "port": 9000, "browser": False}]
    assert signal.getsignal(signal.SIGTERM) is before


def test_open_ends_what_it_started_when_it_is_told_to_end(
    shell: FakeAws, monkeypatch: pytest.MonkeyPatch
) -> None:
    ends: list[str] = []

    def open_app(**_: Any) -> None:
        for name in ("SIGTERM", "SIGHUP"):
            try:
                signal.raise_signal(getattr(signal, name))
            except KeyboardInterrupt:  # what Ctrl-C is: the plugin is stopped on the way out
                ends.append(name)

    monkeypatch.setattr(cli.app_open, "open_app", open_app)
    before = signal.signal(signal.SIGHUP, signal.SIG_DFL)  # the tests may run under nohup
    try:
        assert main(["open", "--stack-name", NAME]) == 0
        assert ends == ["SIGTERM", "SIGHUP"]
        signal.signal(signal.SIGHUP, signal.SIG_IGN)  # what nohup does
        assert main(["open", "--stack-name", NAME]) == 0
    finally:
        signal.signal(signal.SIGHUP, before)
    assert ends == ["SIGTERM", "SIGHUP", "SIGTERM"]


def test_a_certificate_given_beats_self_signed_in_the_file() -> None:
    request = cli.merge_options({"certificate": CERT}, {"self-signed": True})
    assert request.certificate == CERT and not request.self_signed


def test_a_flag_beats_the_files_set_and_a_source_its_files_group() -> None:
    config = {"source": "shop", "set": {"EnableAiAssist": "false", "AlbScheme": "internal",
                                        "SourceDbSecurityGroupId": "sg-file",
                                        "SourceDbHost": "h", "SourceDbEngine": "mysql"}}
    request = cli.merge_options({"ai": True, "public": True}, config)
    assert request.set == {
        "SourceDbSecurityGroupId": "sg-file", "SourceDbHost": "h", "SourceDbEngine": "mysql"}
    assert request.ai and request.public
    for given in ({"source": "other"}, {"source-cidr": "10.9.0.0/24"}):
        assert not [n for n in cli.merge_options(given, config).set if n.startswith("SourceDb")]
    # A port alone does not replace the file's source: the engine says --source finds it.
    request = cli.merge_options({"source-port": 3307}, config)
    assert (request.source, request.source_port) == ("shop", 3307)


def test_a_cluster_endpoint_is_not_looked_up_as_an_instance(aws: FakeAws) -> None:
    _deploy(aws, Person(True), **{
        **FIRST, "source": "aurora.cluster-x.eu-west-1.rds.amazonaws.com"})
    assert "describe_db_instances" not in aws.names()


def test_set_of_a_parameter_with_its_own_option_is_that_option() -> None:
    request = cli.merge_options(
        {"set": {"AllowedIngressCidr": "0.0.0.0/0", "AlbSubnetIds": "a,b", "SourceDbPort": "5",
                 "ContainerCpu": "512"}}, {"set": {}})
    assert request.allow_cidr == "0.0.0.0/0" and request.alb_subnets == ("a", "b")
    assert request.source_port == 5 and request.set == {"ContainerCpu": "512"}
    assert cli.merge_options(
        {"target": "ec2", "set": {"HostSubnetId": "a"}}, {}).subnets == ("a",)
    with pytest.raises(UsageError, match="different things"):
        cli.merge_options({"certificate": "x", "set": {"CertificateArn": "y"}}, {})
    with pytest.raises(UsageError, match="Parameter=Value"):
        cli._parse_pairs("--set", ["ContainerCpu"], "Parameter=Value")


def test_open_ingress_through_set_is_refused(shell: FakeAws, capsys: pytest.CaptureFixture) -> None:
    for value in ("0.0.0.0/0", "0.0.0.0/00"):
        assert main([*ARGS, "--set", f"AllowedIngressCidr={value}", "--yes"]) == 2
        assert "whole internet" in capsys.readouterr().err
    assert _changed_nothing(shell)


def test_every_alias_is_a_parameter_of_its_template() -> None:
    for target, stack in app_deploy.APP_STACKS.items():
        parameters = app_deploy.load_template(stack).parameters
        assert stack.marks <= set(parameters)
        only_fargate = {"AppAccess", "CertificateArn", "CognitoAdminEmail", "AppDomainName",
                        "AllowedIngressCidr"}
        aliases = set(app_deploy.set_aliases(target))
        assert (aliases - only_fargate if target == "ec2" else aliases) <= set(parameters)


def test_the_template_only_comes_from_a_checkout(tmp_path: Path) -> None:
    with pytest.raises(DeployError, match="from a checkout of the repository"):
        app_deploy.load_template(app_deploy.APP_STACKS["ec2"], tmp_path)


def test_the_commands_do_not_import_the_web_ui() -> None:
    code = (
        "import sys; from dsql_migrator.cli.main import build_parser; "
        "build_parser().parse_args(['deploy', '--yes']); "
        "import dsql_migrator.core.app_deploy; "
        "sys.exit([m for m in sys.modules if m.split('.')[0] == 'nicegui'] != [])")
    assert subprocess.run([sys.executable, "-c", code], check=False).returncode == 0


def test_the_terminal(monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture) -> None:
    answers = iter(["9", "x", "2", "", "Y", "n", ""])
    monkeypatch.setattr("builtins.input", lambda _: next(answers))
    terminal = cli.Terminal()
    assert terminal.choose("Which?", ["a", "b"]) == 1
    assert "  1. a\n  2. b\n" in capsys.readouterr().out
    with pytest.raises(Declined):
        terminal.choose("Which?", ["a", "b"])
    assert [terminal.confirm("?") for _ in range(3)] == [True, False, False]


def test_a_terminal_without_input_declines(monkeypatch: pytest.MonkeyPatch) -> None:
    def closed(_: str) -> str:
        raise EOFError

    monkeypatch.setattr("builtins.input", closed)
    assert cli.Terminal().confirm("?") is False


# --- A job that runs in the app --------------------------------------------------------------

LOADING = "A Full Load is running: 1 of 3 tables are done."
NEW_TASK = [_change("Modify", "TaskDefinition", "AWS::ECS::TaskDefinition", "True")]


def _busy(monkeypatch: pytest.MonkeyPatch, known: bool = True) -> list[dict]:
    """The app runs a Full Load; the list gets how each look for it was made."""
    looks: list[dict] = []

    def look(_s3: Any, account: str, region: str, **about: Any) -> RunningJob:
        looks.append({"account": account, "region": region, **about})
        return RunningJob(LOADING, known, True)

    monkeypatch.setattr(app_deploy, "running_job", look)
    return looks


def test_an_update_says_that_it_ends_a_running_full_load(
    aws: FakeAws, monkeypatch: pytest.MonkeyPatch
) -> None:
    looks = _busy(monkeypatch)
    _deployed(aws)
    aws.changes = NEW_TASK
    ask = Person(True)
    _deploy(aws, ask, set={"ContainerCpu": "2048"})
    assert f"WARNING: {LOADING}" in ask.text and "read again from its start" in ask.text
    assert "may be another app's" not in ask.text
    assert ask.asked == [f"Apply this to {NAME}, and end the running job?"]
    assert looks == [{"account": ME, "region": REGION, "stack": NAME, "since": NOW}]


def test_yes_ends_no_running_full_load(aws: FakeAws, monkeypatch: pytest.MonkeyPatch) -> None:
    _busy(monkeypatch)
    _deployed(aws)
    aws.changes = NEW_TASK
    with pytest.raises(DeployError, match="because of --yes: a job is running"):
        _deploy(aws, _nobody(), set={"ContainerCpu": "2048"}, **YES)
    assert "execute_change_set" not in aws.names() and aws.change_set is None


def test_a_job_that_may_be_another_apps_stops_no_update(
    aws: FakeAws, monkeypatch: pytest.MonkeyPatch
) -> None:
    _busy(monkeypatch, known=False)
    _deployed(aws)
    aws.changes = NEW_TASK
    ask = _nobody()
    _deploy(aws, ask, set={"ContainerCpu": "2048"}, **YES)
    assert "may be another app's" in ask.text and "execute_change_set" in aws.names()


@pytest.mark.parametrize("change", [
    _change("Modify", "CdcDeployRole", "AWS::IAM::Role"),
    _change("Modify", "TaskDefinition", "AWS::ECS::TaskDefinition", scope="Tags"),
])
def test_an_update_that_keeps_the_task_warns_about_no_job(
    aws: FakeAws, monkeypatch: pytest.MonkeyPatch, change: dict
) -> None:
    looks = _busy(monkeypatch)
    _deployed(aws)
    aws.changes = [change]
    ask = _nobody()
    _deploy(aws, ask, tags={"team": "data"}, **YES)
    assert not looks and "Full Load or Validation" not in ask.text


def _tag_changes(service: list[dict]) -> list:
    """What CloudFormation lists for a new tag (read on AWS), and ``service``'s own details."""
    group = _change("Modify", "ServiceSecurityGroup", "AWS::EC2::SecurityGroup", scope="Tags")
    role = _change("Modify", "CdcDeployRole", "AWS::IAM::Role")
    role["ResourceChange"]["Details"] = [_detail("AssumeRolePolicyDocument", "Never", "TaskRole.Arn")]
    rule = _change(
        "Modify", "SourceDbEgressByCidr", "AWS::EC2::SecurityGroupEgress", "Conditional"
    )
    rule["ResourceChange"]["Details"] = [
        _detail("GroupId", "Always", "ServiceSecurityGroup.GroupId")
    ]
    task = _change("Modify", "TaskDefinition", "AWS::ECS::TaskDefinition", "Conditional")
    task["ResourceChange"]["Details"] = [
        _detail("ContainerDefinitions", "Always", "CdcDeployRole.Arn"),
        {"Target": {"Attribute": "Tags", "RequiresRecreation": "Never"}, "Evaluation": "Static"},
    ]
    runs = _change("Modify", "Service", "AWS::ECS::Service")
    runs["ResourceChange"]["Details"] = [
        _detail("NetworkConfiguration", "Never", "ServiceSecurityGroup.GroupId"),
        _detail("TaskDefinition", "Never", "TaskDefinition"), *service,
    ]
    return [
        group, _change("Modify", "TaskRole", "AWS::IAM::Role", scope="Tags"), role, rule, task, runs,
    ]


def test_a_new_tag_neither_replaces_nor_restarts_anything(
    aws: FakeAws, monkeypatch: pytest.MonkeyPatch
) -> None:
    _busy(monkeypatch)
    _deployed(aws)
    aws.changes = _tag_changes([])
    ask = _nobody()
    _deploy(aws, ask, tags={"team": "data"}, **YES)
    assert "execute_change_set" in aws.names()
    assert "REPLACED" not in ask.text and "restart" not in ask.text.split("Applying.")[0]


def test_what_a_tag_does_not_explain_still_counts(
    aws: FakeAws, monkeypatch: pytest.MonkeyPatch
) -> None:
    _busy(monkeypatch)
    _deployed(aws)
    aws.changes = _tag_changes([{**_detail("DesiredCount", "Never"), "Evaluation": "Static"}])
    with pytest.raises(DeployError, match="a job is running in the app"):
        _deploy(aws, _nobody(), tags={"team": "data"}, **YES)


def test_destroy_says_that_it_ends_a_running_full_load(
    aws: FakeAws, monkeypatch: pytest.MonkeyPatch
) -> None:
    _busy(monkeypatch)
    _deployed(aws)
    with pytest.raises(DeployError, match="because of --yes: a job is running"):
        _destroy(aws, _nobody(), yes=True)
    assert "delete_stack" not in aws.names()
    ask = Person(NAME)
    _destroy(aws, ask)
    assert f"WARNING: {LOADING}" in ask.text and "delete_stack" in aws.names()
    assert "does not continue this load" in ask.text and "when you retry it" not in ask.text


def test_another_jobs_warning_speaks_of_no_tables(
    aws: FakeAws, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(
        app_deploy, "running_job", lambda *_, **__: RunningJob("A job is running.", True, False)
    )
    _deployed(aws)
    aws.changes = NEW_TASK
    ask = Person(True)
    _deploy(aws, ask, set={"ContainerCpu": "2048"})
    assert "What it already started in AWS" in ask.text and "table" not in ask.text


def test_without_a_task_or_an_answer_the_general_warning_stays(aws: FakeAws) -> None:
    _deployed(aws)
    aws.changes = NEW_TASK
    for change in ({"running": []}, {"errors": {("ecs", "list_tasks"): _error("AccessDenied")}}):
        vars(aws).update(change)
        ask = Person(False)
        with pytest.raises(Declined):
            _deploy(aws, ask, set={"ContainerCpu": "2048"})
        assert "a Full Load or Validation running in it is interrupted" in ask.text


# --- Tags, size and cost ---------------------------------------------------------------------


def _tags_sent(aws: FakeAws) -> dict[str, str]:
    return {t["Key"]: t["Value"] for t in aws.last("create_change_set")["Tags"]}


def test_a_new_stack_gets_its_tags(aws: FakeAws) -> None:
    ask = Person(True)
    result = _deploy(aws, ask, **NEW, tags={"team": "data", "cost center": "42"})
    assert _tags_sent(aws) == {"team": "data", "cost center": "42"}
    assert "Tags: team=data, cost center=42" in ask.text
    assert result.inputs["tags"] == {"team": "data", "cost center": "42"}


def test_an_update_adds_tags_and_keeps_the_others(aws: FakeAws) -> None:
    _deployed(aws)["Tags"] = [
        {"Key": "team", "Value": "data"}, {"Key": "env", "Value": "dev"},
        {"Key": "aws:servicecatalog:productArn", "Value": "arn"},  # no request can name it
    ]
    _deploy(aws, Person(True))
    assert _tags_sent(aws) == {"team": "data", "env": "dev"}
    ask = Person(True)
    _deploy(aws, ask, tags={"env": "prod", "team": "data"})
    assert _tags_sent(aws) == {"team": "data", "env": "prod"} and "  Tags: env=prod" in ask.text


@pytest.mark.parametrize("key", ["", "aws:team", "AWS:x"])
def test_a_tag_that_aws_reserves_is_refused(aws: FakeAws, key: str) -> None:
    with pytest.raises(UsageError, match="not allowed"):
        _deploy(aws, Person(True), **NEW, tags={key: "x"})
    assert not aws.calls


def test_tags_from_the_command_line_and_a_file(tmp_path: Path) -> None:
    path = tmp_path / "deploy.toml"
    assert cli.write_config(path, {"target": "fargate", "tags": {"team": "data", "cost center": "1"}})
    config = cli.read_config(str(path))
    assert config["tags"] == {"team": "data", "cost center": "1"}
    request = cli.merge_options(
        {"set": {}, "tags": cli._parse_pairs("--tag", ["team=core=x"], "Key=Value")}, config, "f")
    assert request.tags == {"team": "core=x", "cost center": "1"}
    path.write_text("[tags]\nteam = 1\n")
    with pytest.raises(UsageError, match="tags is a table of text"):
        cli.read_config(str(path))


def test_a_new_app_is_told_what_a_large_load_needs(aws: FakeAws) -> None:
    ask = Person(True)
    _deploy(aws, ask, **NEW)
    assert "--set ContainerCpu=4096 --set ContainerMemory=8192" in ask.text
    assert "$45 per TB" in ask.text


@pytest.mark.parametrize(("size", "said"), [
    ({"ContainerCpu": "16384", "ContainerMemory": "32768"}, "FullLoadTableParallelism=16"),
    ({"ContainerCpu": "32768", "ContainerMemory": "61440"}, "FullLoadTableParallelism=16"),
    ({"ContainerCpu": "4096", "ContainerMemory": "8192"}, ""),
    ({"ContainerCpu": "16384", "ContainerMemory": "32768", "FullLoadTableParallelism": "16"}, ""),
])
def test_a_large_task_is_told_how_to_use_its_cpus(aws: FakeAws, size: dict, said: str) -> None:
    _deployed(aws)
    ask = Person(True)
    _deploy(aws, ask, set=size)
    assert ("--set FullLoadTableParallelism" in ask.text) is bool(said) and said in ask.text


def test_no_nat_cost_is_named_where_none_is_paid(aws: FakeAws) -> None:
    aws.endpoints = [_endpoint()]
    ask = Person(True)
    _deploy(aws, ask, **NEW)
    assert "per TB" not in ask.text
    ask = Person(True)
    _deploy(FakeAws(), ask, **NEW, subnets=("subnet-pub-a",))
    assert "per TB" not in ask.text
