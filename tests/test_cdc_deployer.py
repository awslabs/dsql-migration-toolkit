# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Unit tests for CdcStackDeployer (cdc-stack CloudFormation updater).

Read-only discovery + the single guarded update_stack mutation, all driven
through a fake boto3 session so no AWS is reached. Mirrors the fake-session
pattern in tests/test_msk_connect_controller.py.
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from typing import Any

import pytest

from dsql_migrator.core.cdc_deployer import (
    CdcDeployError,
    CdcStackDeployer,
)

_ACCOUNT = "123456789012"


class _FakeClient:
    def __init__(self, responses: dict[str, Any], *, raise_on: dict[str, Exception] | None = None):
        self._responses = responses
        self._raise_on = raise_on or {}
        self.calls: list[tuple[str, dict]] = []

    def _maybe_raise(self, op: str) -> None:
        if op in self._raise_on:
            raise self._raise_on[op]

    def describe_stacks(self, **kw: Any) -> Any:
        self.calls.append(("describe_stacks", kw))
        self._maybe_raise("describe_stacks")
        # A list under "describe_stacks" is a scripted sequence of responses (one
        # per call, last repeats) so a test can model a status transition (e.g.
        # UPDATE_ROLLBACK_FAILED -> UPDATE_ROLLBACK_COMPLETE across the recover flow).
        resp = self._responses.get("describe_stacks", {})
        if isinstance(resp, list):
            idx = min(
                sum(1 for c in self.calls if c[0] == "describe_stacks") - 1,
                len(resp) - 1,
            )
            return resp[idx]
        return resp

    def describe_stack_resources(self, **kw: Any) -> Any:
        self.calls.append(("describe_stack_resources", kw))
        self._maybe_raise("describe_stack_resources")
        return self._responses.get("describe_stack_resources", {})

    def continue_update_rollback(self, **kw: Any) -> Any:
        self.calls.append(("continue_update_rollback", kw))
        self._maybe_raise("continue_update_rollback")
        return self._responses.get("continue_update_rollback", {})

    def describe_network_interfaces(self, **kw: Any) -> Any:
        self.calls.append(("describe_network_interfaces", kw))
        self._maybe_raise("describe_network_interfaces")
        return self._responses.get("describe_network_interfaces", {})

    def delete_network_interface(self, **kw: Any) -> Any:
        self.calls.append(("delete_network_interface", kw))
        self._maybe_raise("delete_network_interface")
        return self._responses.get("delete_network_interface", {})

    def update_stack(self, **kw: Any) -> Any:
        self.calls.append(("update_stack", kw))
        self._maybe_raise("update_stack")
        return self._responses.get("update_stack", {})

    def describe_stack_events(self, **kw: Any) -> Any:
        self.calls.append(("describe_stack_events", kw))
        self._maybe_raise("describe_stack_events")
        return self._responses.get("describe_stack_events", {})

    def list_connectors(self, **kw: Any) -> Any:
        self.calls.append(("list_connectors", kw))
        self._maybe_raise("list_connectors")
        return self._responses.get("list_connectors", {})

    def list_stacks(self, **kw: Any) -> Any:
        self.calls.append(("list_stacks", kw))
        self._maybe_raise("list_stacks")
        return self._responses.get("list_stacks", {})

    def create_stack(self, **kw: Any) -> Any:
        self.calls.append(("create_stack", kw))
        self._maybe_raise("create_stack")
        return self._responses.get("create_stack", {})

    def put_object(self, **kw: Any) -> Any:
        self.calls.append(("put_object", kw))
        self._maybe_raise("put_object")
        return self._responses.get("put_object", {})

    def get_caller_identity(self, **kw: Any) -> Any:
        # The deployer's own account: the owner its template upload asserts.
        self.calls.append(("get_caller_identity", kw))
        return {"Account": _ACCOUNT}

    def delete_stack(self, **kw: Any) -> Any:
        self.calls.append(("delete_stack", kw))
        self._maybe_raise("delete_stack")
        return self._responses.get("delete_stack", {})

    def get_bootstrap_brokers(self, **kw: Any) -> Any:
        self.calls.append(("get_bootstrap_brokers", kw))
        self._maybe_raise("get_bootstrap_brokers")
        return self._responses.get("get_bootstrap_brokers", {})


class _FakeSession:
    def __init__(self, client: _FakeClient):
        self._client = client
        self.client_calls: list[tuple[str, Any]] = []

    def client(self, service_name: str, **kw: Any) -> _FakeClient:
        self.client_calls.append((service_name, kw.get("region_name")))
        return self._client


def _dep(client: _FakeClient) -> CdcStackDeployer:
    return CdcStackDeployer("us-east-1", session=_FakeSession(client))


def _stack(status="UPDATE_COMPLETE", params=None, outputs=None):
    stack: dict[str, Any] = {
        "StackStatus": status,
        "Parameters": [
            {"ParameterKey": k, "ParameterValue": v}
            for k, v in (params or {}).items()
        ],
    }
    if outputs is not None:
        stack["Outputs"] = [
            {"OutputKey": k, "OutputValue": v} for k, v in outputs.items()
        ]
    return {"Stacks": [stack]}


# ---------------------------------------------------------------------------
# discover_stack
# ---------------------------------------------------------------------------


def test_discover_ok_stable_stack() -> None:
    client = _FakeClient({"describe_stacks": _stack(params={"VpcId": "vpc-1"})})
    disc = _dep(client).discover_stack("mysql-dsql-cdc-stack")
    assert disc.is_stable is True
    assert disc.current_parameters["VpcId"] == "vpc-1"


def test_stack_parameters_reads_the_describe_shape_once() -> None:
    # cdccore-12: every describe the deployer does reads its parameters through ONE
    # helper, so a stack with no Parameters key (or an empty / null one) is an empty map
    # on each of them -- the Start precondition, its re-read after a rollback recovery
    # and the status probe.
    from dsql_migrator.core.cdc_stack_deployer import _stack_parameters

    assert _stack_parameters({}) == {}
    assert _stack_parameters({"Parameters": None}) == {}
    assert _stack_parameters(
        {"Parameters": [{"ParameterKey": "VpcId", "ParameterValue": "vpc-1"}]}
    ) == {"VpcId": "vpc-1"}
    client = _FakeClient({"describe_stacks": {"Stacks": [{"StackStatus": "CREATE_COMPLETE"}]}})
    assert _dep(client).discover_stack("mysql-dsql-cdc-stack").current_parameters == {}
    client2 = _FakeClient({"describe_stacks": {"Stacks": [{"StackStatus": "CREATE_COMPLETE"}]}})
    probe = _dep(client2).describe_stack_or_none("mysql-dsql-cdc-stack")
    assert probe is not None and probe.current_parameters == {}


def test_discover_missing_stack_raises() -> None:
    client = _FakeClient({}, raise_on={"describe_stacks": RuntimeError("not found")})
    with pytest.raises(CdcDeployError):
        _dep(client).discover_stack("nope")


def test_discover_unstable_state_raises() -> None:
    client = _FakeClient({"describe_stacks": _stack(status="UPDATE_IN_PROGRESS")})
    with pytest.raises(CdcDeployError):
        _dep(client).discover_stack("mysql-dsql-cdc-stack")


def test_discover_rejects_unfilled_placeholder() -> None:
    client = _FakeClient(
        {"describe_stacks": _stack(params={"VpcId": "<FILL_ME: VpcId — your VPC>"})}
    )
    with pytest.raises(CdcDeployError):
        _dep(client).discover_stack("mysql-dsql-cdc-stack")


def test_discover_auto_recovers_rollback_failed(monkeypatch) -> None:
    # A wedged UPDATE_ROLLBACK_FAILED stack auto-recovers: discover_stack continues
    # the rollback skipping the stuck resource, then returns the now-stable stack.
    monkeypatch.setattr("time.sleep", lambda _s: None)
    client = _FakeClient(
        {
            # 1st read: FAILED. Recover polls status; then final read is COMPLETE.
            "describe_stacks": [
                _stack(status="UPDATE_ROLLBACK_FAILED", params={"VpcId": "vpc-1"}),
                _stack(status="UPDATE_ROLLBACK_COMPLETE", params={"VpcId": "vpc-1"}),
                _stack(status="UPDATE_ROLLBACK_COMPLETE", params={"VpcId": "vpc-1"}),
            ],
            "describe_stack_resources": {
                "StackResources": [
                    {
                        "LogicalResourceId": "DebeziumSourceConnector",
                        "ResourceStatus": "UPDATE_FAILED",
                    },
                    {
                        "LogicalResourceId": "MskCluster",
                        "ResourceStatus": "UPDATE_COMPLETE",
                    },
                    # CloudFormation refuses to skip these two.
                    {
                        "LogicalResourceId": "ConnectorRole",
                        "ResourceStatus": "UPDATE_FAILED",
                        "ResourceStatusReason": "Resource update cancelled",
                    },
                    {
                        "LogicalResourceId": "OldLogGroup",
                        "ResourceStatus": "DELETE_FAILED",
                    },
                ]
            },
        }
    )
    disc = _dep(client).discover_stack("mysql-dsql-cdc-stack")
    assert disc.is_stable is True
    # It skipped exactly the FAILED resource when continuing the rollback.
    cont = [c for c in client.calls if c[0] == "continue_update_rollback"]
    assert cont, "expected continue_update_rollback to be called"
    assert cont[0][1].get("ResourcesToSkip") == ["DebeziumSourceConnector"]


def _wedged(raise_on: dict[str, Exception], resources: list[dict] | None = None) -> _FakeClient:
    return _FakeClient(
        {
            "describe_stacks": _stack(status="UPDATE_ROLLBACK_FAILED"),
            "describe_stack_resources": {"StackResources": resources or []},
        },
        raise_on=raise_on,
    )


def test_discover_rollback_failed_stays_failed_when_recovery_errors(caplog) -> None:
    # An app stack created from an earlier template does not grant the call. Nothing runs, so
    # "wait" never helped: the message gives the command that puts the stack right.
    client = _wedged(
        {"continue_update_rollback": RuntimeError("AccessDenied: not authorized\nmore")},
        [{"LogicalResourceId": "DsqlSinkConnector", "ResourceStatus": "UPDATE_FAILED"}],
    )
    with pytest.raises(CdcDeployError) as caught:
        _dep(client).discover_stack("mysql-dsql-cdc-stack")
    message = str(caught.value)
    assert "stuck in 'UPDATE_ROLLBACK_FAILED'. Its last update failed and was not undone." in message
    assert "Resources tab" not in message  # the names are in the command
    assert "Wait for the current operation" not in message
    assert "could not: AccessDenied: not authorized. " in message and "more" not in message
    assert message.endswith(
        "aws cloudformation continue-update-rollback --stack-name mysql-dsql-cdc-stack "
        "--region us-east-1 --resources-to-skip DsqlSinkConnector"
    )
    assert "AccessDenied" in caplog.text


def test_discover_waits_before_it_reads_a_continued_rollback(monkeypatch) -> None:
    # Right after the call the stack can still show its old status, which is not the outcome.
    client = _wedged({})
    monkeypatch.setattr("time.sleep", lambda _s: client._responses.update(
        describe_stacks=_stack(status="UPDATE_ROLLBACK_COMPLETE")))
    assert _dep(client).discover_stack("s").stack_status == "UPDATE_ROLLBACK_COMPLETE"


def test_discover_rollback_failed_again_names_what_to_skip(monkeypatch) -> None:
    # The continued rollback failed too, and the resources cannot be read.
    monkeypatch.setattr("time.sleep", lambda _s: None)
    client = _wedged({"describe_stack_resources": RuntimeError("no")})
    with pytest.raises(CdcDeployError, match="--resources-to-skip <the resources that are"):
        _dep(client).discover_stack("s")


def test_discover_says_wait_while_a_continued_rollback_still_runs(monkeypatch) -> None:
    monkeypatch.setattr("time.sleep", lambda _s: None)
    client = _FakeClient({"describe_stacks": [
        _stack(status="UPDATE_ROLLBACK_FAILED"), _stack(status="UPDATE_ROLLBACK_IN_PROGRESS")]})
    with pytest.raises(CdcDeployError, match="Wait for the current operation to finish"):
        _dep(client).discover_stack("s")


@pytest.mark.parametrize(
    ("status", "text"),
    [
        ("UPDATE_FAILED", "aws cloudformation rollback-stack --stack-name s"),
        ("ROLLBACK_COMPLETE", "Use Delete CDC infrastructure, then deploy it again."),
        ("DELETE_FAILED", "Use Delete CDC infrastructure, then deploy it again."),
    ],
)
def test_discover_of_a_settled_stack_never_says_wait(status: str, text: str) -> None:
    with pytest.raises(CdcDeployError) as caught:
        _dep(_FakeClient({"describe_stacks": _stack(status=status)})).discover_stack("s")
    assert text in str(caught.value) and "Wait for" not in str(caught.value)


# ---------------------------------------------------------------------------
# submit_update
# ---------------------------------------------------------------------------


def test_submit_update_overrides_and_carries_forward() -> None:
    client = _FakeClient(
        {"describe_stacks": _stack(params={"VpcId": "vpc-1", "TableIncludeList": "old"})}
    )
    changed = _dep(client).submit_update(
        "mysql-dsql-cdc-stack", [("TableIncludeList", "cdc_demo.orders")]
    )
    assert changed is True
    update_call = next(c for c in client.calls if c[0] == "update_stack")
    params = {p["ParameterKey"]: p for p in update_call[1]["Parameters"]}
    # Tool-known override carries a new value...
    assert params["TableIncludeList"]["ParameterValue"] == "cdc_demo.orders"
    # ...infra param is carried forward unchanged.
    assert params["VpcId"].get("UsePreviousValue") is True
    assert update_call[1]["UsePreviousTemplate"] is True


def test_submit_update_sends_the_given_template_instead_of_the_previous_one() -> None:
    # G19: Start CDC sends the BUNDLED template, which is how a stack deployed by an
    # earlier version gets this version's connector configuration (no gtid.source.excludes
    # ".*") at its next Start -- the update must carry it, never UsePreviousTemplate.
    client = _FakeClient({"describe_stacks": _stack(params={"VpcId": "vpc-1"})})
    _dep(client).submit_update(
        "mysql-dsql-cdc-stack", [("TableIncludeList", "x")], template_body="TEMPLATE_BODY"
    )
    update_call = next(c for c in client.calls if c[0] == "update_stack")
    assert update_call[1]["TemplateBody"] == "TEMPLATE_BODY"
    assert "UsePreviousTemplate" not in update_call[1]
    # Over CloudFormation's 51,200-byte inline limit it is staged in S3 and passed by URL.
    big = "x" * 60000
    client2 = _FakeClient({"describe_stacks": _stack(params={"VpcId": "vpc-1"})})
    dep = _dep(client2)
    dep.template_s3_bucket = "plugin-bucket"
    dep.submit_update("mysql-dsql-cdc-stack", [("TableIncludeList", "x")], template_body=big)
    put = next(c for c in client2.calls if c[0] == "put_object")
    update2 = next(c for c in client2.calls if c[0] == "update_stack")
    assert put[1]["Body"] in (big, big.encode("utf-8"))
    assert put[1]["ExpectedBucketOwner"] == _ACCOUNT  # the bucket must be this account's
    assert "TemplateURL" in update2[1] and "TemplateBody" not in update2[1]
    assert "UsePreviousTemplate" not in update2[1]


def test_submit_update_no_changes_returns_false() -> None:
    client = _FakeClient(
        {"describe_stacks": _stack(params={"TableIncludeList": "x"})},
        raise_on={"update_stack": RuntimeError("No updates are to be performed.")},
    )
    assert _dep(client).submit_update("mysql-dsql-cdc-stack", [("TableIncludeList", "x")]) is False


def test_submit_update_other_error_raises() -> None:
    client = _FakeClient(
        {"describe_stacks": _stack(params={})},
        raise_on={"update_stack": RuntimeError("AccessDenied")},
    )
    with pytest.raises(CdcDeployError):
        _dep(client).submit_update("mysql-dsql-cdc-stack", [("TableIncludeList", "x")])


# ---------------------------------------------------------------------------
# poll_events
# ---------------------------------------------------------------------------


def test_poll_events_chronological_and_after_since() -> None:
    t0 = datetime(2026, 6, 22, 12, 0, 0, tzinfo=timezone.utc)
    events = {
        "StackEvents": [  # API returns newest-first
            {"Timestamp": t0 + timedelta(seconds=20), "LogicalResourceId": "Sink", "ResourceStatus": "CREATE_COMPLETE"},
            {"Timestamp": t0 + timedelta(seconds=10), "LogicalResourceId": "Src", "ResourceStatus": "CREATE_IN_PROGRESS", "ResourceStatusReason": "Resource creation Initiated"},
            {"Timestamp": t0 - timedelta(seconds=5), "LogicalResourceId": "Old", "ResourceStatus": "STALE"},
        ]
    }
    client = _FakeClient({"describe_stack_events": events})
    out = _dep(client).poll_events("mysql-dsql-cdc-stack", since=t0)
    # Only events after `since`, oldest-first.
    assert [m for _, m in out] == [
        "Src CREATE_IN_PROGRESS — Resource creation Initiated",
        "Sink CREATE_COMPLETE",
    ]


def test_poll_events_empty_on_error() -> None:
    client = _FakeClient({}, raise_on={"describe_stack_events": RuntimeError("x")})
    assert _dep(client).poll_events("s", since=datetime.now(timezone.utc)) == []


# ---------------------------------------------------------------------------
# connector_state / stack_status
# ---------------------------------------------------------------------------


def test_connector_state_found() -> None:
    client = _FakeClient(
        {"list_connectors": {"connectors": [{"connectorName": "c", "connectorState": "RUNNING"}]}}
    )
    assert _dep(client).connector_state("c") == "RUNNING"


def test_connector_state_absent_is_none() -> None:
    client = _FakeClient({"list_connectors": {"connectors": []}})
    assert _dep(client).connector_state("c") is None


def test_list_cdc_stacks_filters_family_and_excludes_deleted() -> None:
    # Account-scoped discovery: keep only the mysql-dsql-cdc-* family and drop
    # DELETE_COMPLETE (a gone stack), so the CDC screen can adopt a real existing one.
    client = _FakeClient({"list_stacks": {"StackSummaries": [
        {"StackName": "mysql-dsql-cdc-seoul-test", "StackStatus": "UPDATE_COMPLETE"},
        {"StackName": "mysql-dsql-cdc-orders", "StackStatus": "CREATE_COMPLETE"},
        {"StackName": "mysql-dsql-cdc-old", "StackStatus": "DELETE_COMPLETE"},   # gone
        {"StackName": "some-other-stack", "StackStatus": "CREATE_COMPLETE"},     # not ours
    ]}})
    assert _dep(client).list_cdc_stacks() == [
        ("mysql-dsql-cdc-seoul-test", "UPDATE_COMPLETE"),
        ("mysql-dsql-cdc-orders", "CREATE_COMPLETE"),
    ]


def test_list_cdc_stacks_empty_on_read_error() -> None:
    # Best-effort: a read error (e.g. deploy role lacks cloudformation:ListStacks)
    # must degrade to [] so discovery never blocks the screen.
    client = _FakeClient({}, raise_on={"list_stacks": RuntimeError("AccessDenied")})
    assert _dep(client).list_cdc_stacks() == []


def test_list_cdc_stacks_paginates() -> None:
    from dsql_migrator.core.cdc_deployer import CdcStackDeployer

    pages = [
        {"StackSummaries": [
            {"StackName": "mysql-dsql-cdc-a", "StackStatus": "CREATE_COMPLETE"}],
         "NextToken": "t2"},
        {"StackSummaries": [
            {"StackName": "mysql-dsql-cdc-b", "StackStatus": "UPDATE_COMPLETE"}]},
    ]

    class _Paged:
        def __init__(self) -> None:
            self.n = 0
            self.tokens: list = []

        def list_stacks(self, **kw: Any) -> Any:
            self.tokens.append(kw.get("NextToken"))
            page = pages[self.n]
            self.n += 1
            return page

    paged = _Paged()
    result = CdcStackDeployer("us-east-1", session=_FakeSession(paged)).list_cdc_stacks()
    assert result == [
        ("mysql-dsql-cdc-a", "CREATE_COMPLETE"),
        ("mysql-dsql-cdc-b", "UPDATE_COMPLETE"),
    ]
    # First call has no token; the second follows NextToken from page 1.
    assert paged.tokens == [None, "t2"]


def test_connector_state_raises_on_read_error() -> None:
    # A read/API error must PROPAGATE (it was previously swallowed to None, which is
    # indistinguishable from "connector absent" and made a RUNNING-wait loop on
    # "creating…" forever with no surfaced cause). None is reserved for a connector
    # genuinely absent from a SUCCESSFULLY-read list.
    client = _FakeClient({}, raise_on={"list_connectors": RuntimeError("throttled")})
    with pytest.raises(RuntimeError):
        _dep(client).connector_state("c")


def test_stack_status_returns_value() -> None:
    client = _FakeClient({"describe_stacks": _stack(status="UPDATE_COMPLETE")})
    assert _dep(client).stack_status("s") == "UPDATE_COMPLETE"


def test_stack_status_checked_returns_none_only_when_stack_absent() -> None:
    # A CloudFormation "does not exist" ValidationError means the stack is GONE (the
    # Delete path's success signal) -> None, not an error.
    client = _FakeClient({}, raise_on={"describe_stacks": RuntimeError(
        "ValidationError: Stack with id s does not exist")})
    assert _dep(client).stack_status_checked("s") is None


def test_stack_status_checked_raises_on_read_error() -> None:
    # A read/credential error (expired token, throttle, access lost) must PROPAGATE so
    # a wait loop can fail fast on it, instead of being collapsed to None and mistaken
    # for "still in progress" / "gone". The best-effort stack_status still swallows it.
    client = _FakeClient({}, raise_on={"describe_stacks": RuntimeError(
        "ExpiredToken: token expired")})
    with pytest.raises(RuntimeError):
        _dep(client).stack_status_checked("s")
    assert _dep(client).stack_status("s") is None  # best-effort wrapper swallows


def test_region_forwarded() -> None:
    client = _FakeClient({"describe_stacks": _stack()})
    session = _FakeSession(client)
    CdcStackDeployer("eu-west-1", session=session).discover_stack("s")
    assert session.client_calls[0] == ("cloudformation", "eu-west-1")


# ---------------------------------------------------------------------------
# describe_stack_or_none (non-raising existence probe)
# ---------------------------------------------------------------------------


def test_describe_stack_or_none_present() -> None:
    client = _FakeClient({"describe_stacks": _stack(params={"VpcId": "vpc-1"})})
    disc = _dep(client).describe_stack_or_none("mysql-dsql-cdc-stack")
    assert disc is not None
    assert disc.current_parameters["VpcId"] == "vpc-1"
    assert disc.is_stable is True


def test_describe_stack_or_none_absent_returns_none() -> None:
    client = _FakeClient(
        {},
        raise_on={
            "describe_stacks": RuntimeError(
                "Stack with id mysql-dsql-cdc-stack does not exist"
            )
        },
    )
    assert _dep(client).describe_stack_or_none("mysql-dsql-cdc-stack") is None


def test_describe_stack_or_none_empty_list_returns_none() -> None:
    client = _FakeClient({"describe_stacks": {"Stacks": []}})
    assert _dep(client).describe_stack_or_none("mysql-dsql-cdc-stack") is None


def test_describe_stack_or_none_unexpected_error_raises() -> None:
    client = _FakeClient(
        {}, raise_on={"describe_stacks": RuntimeError("AccessDenied")}
    )
    with pytest.raises(CdcDeployError):
        _dep(client).describe_stack_or_none("mysql-dsql-cdc-stack")


def test_describe_stack_or_none_unstable_marks_not_stable() -> None:
    client = _FakeClient({"describe_stacks": _stack(status="ROLLBACK_COMPLETE")})
    disc = _dep(client).describe_stack_or_none("mysql-dsql-cdc-stack")
    assert disc is not None and disc.is_stable is False
    assert disc.stack_status == "ROLLBACK_COMPLETE"


# ---------------------------------------------------------------------------
# create_stack
# ---------------------------------------------------------------------------


def test_create_stack_sends_full_params_and_named_iam() -> None:
    client = _FakeClient({"create_stack": {"StackId": "arn:stack"}})
    _dep(client).create_stack(
        "mysql-dsql-cdc-stack",
        "TEMPLATE_BODY",
        [("VpcId", "vpc-1"), ("DeploySink", "false")],
    )
    call = next(c for c in client.calls if c[0] == "create_stack")
    kw = call[1]
    assert kw["TemplateBody"] == "TEMPLATE_BODY"
    assert kw["Capabilities"] == ["CAPABILITY_NAMED_IAM"]
    # All parameters carry an explicit value (no UsePreviousValue on a create).
    params = {p["ParameterKey"]: p for p in kw["Parameters"]}
    assert params["VpcId"]["ParameterValue"] == "vpc-1"
    assert params["DeploySink"]["ParameterValue"] == "false"
    assert all("UsePreviousValue" not in p for p in kw["Parameters"])


@pytest.mark.parametrize(("stack", "answer", "sent"), [
    ("my-app", {"Stacks": [{"Tags": [
        {"Key": "team", "Value": "data"}, {"Key": "aws:servicecatalog:productArn", "Value": "arn"},
    ]}]}, [{"Key": "team", "Value": "data"}]),
    ("my-app", {"Stacks": [{}]}, None),
    ("my-app", {}, None),  # it could not be read: the deploy goes on
    ("", {"Stacks": [{"Tags": [{"Key": "team", "Value": "data"}]}]}, None),
])
def test_the_cdc_stack_gets_the_tags_of_the_apps_stack(
    monkeypatch: pytest.MonkeyPatch, stack: str, answer: dict, sent: Any
) -> None:
    monkeypatch.setenv("DSQL_MIGRATOR_APP_STACK", stack)
    client = _FakeClient({"describe_stacks": answer})
    _dep(client).create_stack("dsql-cdc-stack", "T", [("VpcId", "vpc-1")])
    assert [kw for op, kw in client.calls if op == "describe_stacks"] == (
        [{"StackName": stack}] if stack else []
    )
    assert client.calls[-1][1].get("Tags") == sent


def test_create_stack_oversize_template_uses_template_url() -> None:
    # A template over the 51,200-byte inline limit is staged in the plugin bucket
    # and passed as TemplateURL (not TemplateBody), with a put_object upload.
    client = _FakeClient({"create_stack": {}})
    dep = _dep(client)
    dep.template_s3_bucket = "mysql-dsql-migrator-plugins-acct-us-east-1"
    big_template = "x" * 60000
    dep.create_stack("mysql-dsql-cdc-stack", big_template, [("VpcId", "vpc-1")])
    put = next(c for c in client.calls if c[0] == "put_object")
    assert put[1]["Bucket"] == "mysql-dsql-migrator-plugins-acct-us-east-1"
    assert put[1]["Key"] == "cdc-plugins/cdc-stack.yaml"
    assert put[1]["ExpectedBucketOwner"] == _ACCOUNT
    create = next(c for c in client.calls if c[0] == "create_stack")
    assert "TemplateBody" not in create[1]
    assert create[1]["TemplateURL"].endswith("cdc-plugins/cdc-stack.yaml")
    # Region-specific virtual-hosted endpoint (deployer region us-east-1), NOT the
    # global s3.amazonaws.com which would PermanentRedirect a non-us-east-1 bucket.
    assert create[1]["TemplateURL"] == (
        "https://mysql-dsql-migrator-plugins-acct-us-east-1.s3.us-east-1.amazonaws.com/"
        "cdc-plugins/cdc-stack.yaml"
    )


def test_create_stack_template_url_uses_deployer_region() -> None:
    # Cross-region portability: the TemplateURL must carry the deployer's region so
    # a Seoul (ap-northeast-2) bucket is addressed via its own regional endpoint.
    client = _FakeClient({"create_stack": {}})
    dep = CdcStackDeployer("ap-northeast-2", session=_FakeSession(client))
    dep.template_s3_bucket = "mysql-dsql-migrator-plugins-acct-ap-northeast-2"
    dep.create_stack("mysql-dsql-cdc-stack", "y" * 60000, [("VpcId", "vpc-1")])
    create = next(c for c in client.calls if c[0] == "create_stack")
    assert create[1]["TemplateURL"] == (
        "https://mysql-dsql-migrator-plugins-acct-ap-northeast-2.s3.ap-northeast-2."
        "amazonaws.com/cdc-plugins/cdc-stack.yaml"
    )


def test_create_stack_oversize_template_without_bucket_raises() -> None:
    client = _FakeClient({"create_stack": {}})
    dep = _dep(client)  # no template_s3_bucket set
    with pytest.raises(CdcDeployError) as exc:
        dep.create_stack("mysql-dsql-cdc-stack", "y" * 60000, [("VpcId", "vpc-1")])
    assert "inline limit" in str(exc.value)


def test_create_stack_already_exists_raises() -> None:
    client = _FakeClient(
        {}, raise_on={"create_stack": RuntimeError("AlreadyExistsException: exists")}
    )
    with pytest.raises(CdcDeployError) as exc:
        _dep(client).create_stack("mysql-dsql-cdc-stack", "T", [("VpcId", "vpc-1")])
    assert "already exists" in str(exc.value)


def test_create_stack_other_error_raises() -> None:
    client = _FakeClient(
        {}, raise_on={"create_stack": RuntimeError("ValidationError: bad")}
    )
    with pytest.raises(CdcDeployError):
        _dep(client).create_stack("mysql-dsql-cdc-stack", "T", [("VpcId", "vpc-1")])


def test_create_stack_uses_cloudformation_client() -> None:
    client = _FakeClient({"create_stack": {}})
    session = _FakeSession(client)
    CdcStackDeployer("us-east-1", session=session).create_stack(
        "s", "T", [("VpcId", "vpc-1")]
    )
    assert session.client_calls[0] == ("cloudformation", "us-east-1")


# ---------------------------------------------------------------------------
# delete_stack
# ---------------------------------------------------------------------------


def test_delete_stack_calls_api() -> None:
    client = _FakeClient({"delete_stack": {}})
    _dep(client).delete_stack("mysql-dsql-cdc-stack")
    call = next(c for c in client.calls if c[0] == "delete_stack")
    assert call[1]["StackName"] == "mysql-dsql-cdc-stack"


def test_delete_stack_error_raises() -> None:
    client = _FakeClient(
        {}, raise_on={"delete_stack": RuntimeError("AccessDenied")}
    )
    with pytest.raises(CdcDeployError):
        _dep(client).delete_stack("mysql-dsql-cdc-stack")


def test_delete_stack_retains_only_the_resources_it_is_given() -> None:
    client = _FakeClient({"delete_stack": {}})
    _dep(client).delete_stack("mysql-dsql-cdc-stack")
    _dep(client).delete_stack("mysql-dsql-cdc-stack", retain=["ConnectorSubnetA"])
    first, second = [c[1] for c in client.calls if c[0] == "delete_stack"]
    assert "RetainResources" not in first
    assert second["RetainResources"] == ["ConnectorSubnetA"]


def test_failed_resources_and_their_detached_enis() -> None:
    # A DELETE_FAILED stack blocked by leftover (detached) ENIs of an older stack's Lambda on the
    # connector subnet: only the resources that failed are listed, and only the detached
    # ENI is deleted, never the in-use one.
    client = _FakeClient(
        {
            "describe_stack_resources": {
                "StackResources": [
                    {
                        "LogicalResourceId": "ConnectorSubnetA",
                        "ResourceType": "AWS::EC2::Subnet",
                        "PhysicalResourceId": "subnet-abc",
                        "ResourceStatus": "DELETE_FAILED",
                    },
                    {
                        "LogicalResourceId": "ConnectorSecurityGroup",
                        "ResourceType": "AWS::EC2::SecurityGroup",
                        "PhysicalResourceId": "sg-xyz",
                        "ResourceStatus": "DELETE_FAILED",
                    },
                    {
                        "LogicalResourceId": "MskCluster",
                        "ResourceType": "AWS::MSK::ServerlessCluster",
                        "PhysicalResourceId": "arn:msk",
                        "ResourceStatus": "DELETE_COMPLETE",
                    },
                ]
            },
            "describe_network_interfaces": {
                "NetworkInterfaces": [
                    {"NetworkInterfaceId": "eni-1", "Status": "available"},
                    {"NetworkInterfaceId": "eni-2", "Status": "in-use"},
                ]
            },
        },
    )
    failed = _dep(client).failed_resources("mysql-dsql-cdc-stack")
    assert failed == [
        {"logical": "ConnectorSubnetA", "physical": "subnet-abc", "type": "AWS::EC2::Subnet"},
        {
            "logical": "ConnectorSecurityGroup",
            "physical": "sg-xyz",
            "type": "AWS::EC2::SecurityGroup",
        },
    ]
    _dep(client).delete_detached_enis(failed)
    deleted = [c for c in client.calls if c[0] == "delete_network_interface"]
    assert [c[1]["NetworkInterfaceId"] for c in deleted] == ["eni-1"]


def test_unreadable_failed_resources_are_not_none_failed() -> None:
    client = _FakeClient(
        {}, raise_on={"describe_stack_resources": RuntimeError("AccessDenied")}
    )
    with pytest.raises(RuntimeError):
        _dep(client).failed_resources("mysql-dsql-cdc-stack")


def test_detached_eni_cleanup_is_best_effort() -> None:
    client = _FakeClient(
        {}, raise_on={"describe_network_interfaces": RuntimeError("AccessDenied")}
    )
    _dep(client).delete_detached_enis([{"type": "AWS::EC2::Subnet", "physical": "subnet-1"}])


# ---------------------------------------------------------------------------
# get_stack_output / get_bootstrap_brokers
# ---------------------------------------------------------------------------


def test_get_stack_output_found() -> None:
    client = _FakeClient(
        {"describe_stacks": _stack(outputs={"MskClusterArn": "arn:msk"})}
    )
    assert _dep(client).get_stack_output("s", "MskClusterArn") == "arn:msk"


def test_get_stack_output_absent_is_none() -> None:
    client = _FakeClient({"describe_stacks": _stack(outputs={"Other": "x"})})
    assert _dep(client).get_stack_output("s", "MskClusterArn") is None


def test_get_stack_output_error_is_none() -> None:
    client = _FakeClient({}, raise_on={"describe_stacks": RuntimeError("boom")})
    assert _dep(client).get_stack_output("s", "MskClusterArn") is None


def test_get_bootstrap_brokers_returns_sasl_iam() -> None:
    client = _FakeClient(
        {"get_bootstrap_brokers": {"BootstrapBrokerStringSaslIam": "b-1:9098"}}
    )
    assert _dep(client).get_bootstrap_brokers("arn:msk") == "b-1:9098"


def test_get_bootstrap_brokers_uses_kafka_client() -> None:
    client = _FakeClient(
        {"get_bootstrap_brokers": {"BootstrapBrokerStringSaslIam": "b-1:9098"}}
    )
    session = _FakeSession(client)
    CdcStackDeployer("us-east-1", session=session).get_bootstrap_brokers("arn:msk")
    assert session.client_calls[0] == ("kafka", "us-east-1")
    call = next(c for c in client.calls if c[0] == "get_bootstrap_brokers")
    assert call[1]["ClusterArn"] == "arn:msk"


def test_get_bootstrap_brokers_empty_raises() -> None:
    client = _FakeClient({"get_bootstrap_brokers": {}})
    with pytest.raises(CdcDeployError):
        _dep(client).get_bootstrap_brokers("arn:msk")


def test_get_bootstrap_brokers_error_raises() -> None:
    client = _FakeClient(
        {}, raise_on={"get_bootstrap_brokers": RuntimeError("not active")}
    )
    with pytest.raises(CdcDeployError):
        _dep(client).get_bootstrap_brokers("arn:msk")


# ---------------------------------------------------------------------------
# build_cdc_stack_deployer: optional assume-role
# ---------------------------------------------------------------------------


def test_build_cdc_stack_deployer_without_assume_role_uses_profile() -> None:
    from dsql_migrator.core.cdc_deployer import build_cdc_stack_deployer

    dep = build_cdc_stack_deployer("us-east-1", aws_profile="myprofile")
    assert dep._aws_profile == "myprofile"
    assert dep._session is None  # no assumed session; builds on demand


def test_build_cdc_stack_deployer_with_assume_role_injects_session() -> None:
    from dsql_migrator.core.cdc_deployer import build_cdc_stack_deployer

    class _FakeSts:
        def __init__(self) -> None:
            self.calls: list[dict] = []

        def assume_role(self, **kw):
            self.calls.append(kw)
            return {
                "Credentials": {
                    "AccessKeyId": "A",
                    "SecretAccessKey": "S",
                    "SessionToken": "T",
                }
            }

    factory_calls: list[dict] = []

    class _Sess:
        def client(self, *a, **k):
            return object()

    def factory(**kw):
        factory_calls.append(kw)
        return _Sess()

    sts = _FakeSts()
    dep = build_cdc_stack_deployer(
        "us-east-1",
        assume_role_arn="arn:aws:iam::1:role/CdcDeploy",
        sts_client=sts,
        session_factory=factory,
    )
    # The deployer holds the assumed-role session; profile path is bypassed.
    assert dep._session is not None
    assert dep._aws_profile is None
    assert sts.calls[0]["RoleArn"] == "arn:aws:iam::1:role/CdcDeploy"
    # The session was built from the temp credentials.
    assert factory_calls[-1]["aws_session_token"] == "T"


def test_build_cdc_stack_deployer_none_assume_role_makes_no_sts_call() -> None:
    from dsql_migrator.core.cdc_deployer import build_cdc_stack_deployer

    # With assume_role_arn=None, no STS/session_factory is touched at all.
    sentinel: list = []
    dep = build_cdc_stack_deployer(
        "us-east-1",
        aws_profile=None,
        assume_role_arn=None,
        session_factory=lambda **kw: sentinel.append(kw),
    )
    assert dep._session is None
    assert sentinel == []  # factory never invoked


# ---------------------------------------------------------------------------
# Stall-watchdog liveness: a long CDC wait must heartbeat so a healthy,
# still-provisioning job is never reaped (audit fix #9).
# ---------------------------------------------------------------------------


class _SlowSettleDeployer:
    """Fake deployer whose stack stays *_IN_PROGRESS for N polls, then settles.

    Emits NO stack events (the realistic worst case: MSK can pass many minutes
    between events), so the only thing that can keep the job's liveness fresh
    across the wait is _StageDriver.heartbeat().
    """

    def __init__(self, *, in_progress_polls: int) -> None:
        self._remaining = in_progress_polls

    def poll_events(self, stack_name: str, since: datetime) -> list:
        return []  # no events between polls -- liveness must come from heartbeat

    def stack_status(self, stack_name: str) -> str:
        if self._remaining > 0:
            self._remaining -= 1
            return "CREATE_IN_PROGRESS"
        return "CREATE_COMPLETE"

    def stack_status_checked(self, stack_name: str) -> str:
        return self.stack_status(stack_name)


def test_cdc_wait_heartbeats_so_watchdog_does_not_reap_healthy_job() -> None:
    from dsql_migrator.core.cdc_deployer import _StageDriver, _wait_stack_settles
    from dsql_migrator.core.job_manager import JobManager

    # A controllable monotonic clock. Real CDC waits poll far more often than the
    # stall window is long (interval ~15-30s vs a 900s timeout), so each poll's
    # heartbeat keeps the job fresh. Model that here: stall window 10s, each poll
    # advances 4s (< 10s) and reaps. WITHOUT the per-poll heartbeat the cumulative
    # idle across 3 polls (12s) would exceed 10s and reap the healthy job; WITH it,
    # the max idle between a heartbeat and the next reap is one 4s step, so it
    # survives until the stack settles.
    now = [1000.0]
    manager = JobManager(stall_timeout_seconds=10.0, clock=lambda: now[0])

    settled: dict = {}

    def work(handle) -> None:
        driver = _StageDriver(
            handle,
            stages=(("stack_create", "Creating"),),
            on_log=lambda ts, msg: None,
            # Each "sleep" advances the clock one poll interval (< stall window)
            # and runs a reap, exactly as the real watchdog would mid-wait.
            sleep=lambda _interval: (
                now.__setitem__(0, now[0] + 4.0),
                manager.reap_stalled_jobs(),
            ),
        )
        status = _wait_stack_settles(
            _SlowSettleDeployer(in_progress_polls=3),
            "mysql-dsql-cdc-stack",
            driver=driver,
            since=datetime.now(timezone.utc),
            timeout=10_000.0,
            interval=1.0,
        )
        settled["status"] = status

    job_id = manager.submit(work)
    assert manager.wait(job_id, timeout=5.0)
    job = manager.get_status(job_id)

    # The wait ran to a clean settle and the job is NOT reaped/FAILED, proving the
    # per-poll heartbeat refreshed liveness across an event-sparse, multi-window
    # provisioning wait.
    assert settled["status"] == "CREATE_COMPLETE"
    assert job.status == "DONE"
    assert manager.get_error(job_id) is None


class _ExpiredCredsDeployer:
    """Fake whose stack-status read raises ExpiredToken every poll -- the deployer's
    single 1 h assumed-role session expired mid-deploy, so every CloudFormation read
    now fails. Emits no stack events."""

    def poll_events(self, stack_name: str, since: datetime) -> list:
        return []

    def stack_status_checked(self, stack_name: str) -> str:
        raise RuntimeError(
            "ExpiredToken: The security token included in the request is expired"
        )


def test_wait_stack_settles_fails_fast_on_expired_credentials() -> None:
    # The observed failure: 1 h assumed-role creds expire during a long op (connector
    # waits run 45 min each; an AZ-retry delete+recreate passes an hour). Every CFN
    # status read then raises ExpiredToken; the OLD code swallowed it to None, read the
    # None as "transient, keep polling", and burned the whole timeout before wrongly
    # reporting "Stack operation timed out." on a stack that had actually completed.
    # The wait must now fail FAST with the real, credential-aware cause.
    from dsql_migrator.core.cdc_deployer import (
        CdcDeployError,
        _StageDriver,
        _wait_stack_settles,
    )
    from dsql_migrator.core.job_manager import JobManager

    captured: dict = {}
    manager = JobManager()

    def work(handle) -> None:
        driver = _StageDriver(
            handle,
            stages=(("stack_create", "Creating"),),
            on_log=lambda ts, msg: None,
            sleep=lambda _interval: None,
        )
        try:
            _wait_stack_settles(
                _ExpiredCredsDeployer(),
                "mysql-dsql-cdc-stack",
                driver=driver,
                since=datetime.now(timezone.utc),
                timeout=10_000.0,  # huge: proves it fails on the CAUSE, not the deadline
                interval=1.0,
            )
        except CdcDeployError as exc:
            captured["error"] = str(exc)

    job_id = manager.submit(work)
    assert manager.wait(job_id, timeout=5.0)
    # Failed on the credential cause, NOT a timeout, and with actionable guidance.
    assert "ExpiredToken" in captured["error"]
    assert "expired" in captured["error"].lower()
    assert "timed out" not in captured["error"].lower()


class _FlakyReadDeployer:
    """Fake whose status read raises a NON-terminal (throttle) error the first
    ``blips`` polls, then reads CREATE_COMPLETE."""

    def __init__(self, *, blips: int) -> None:
        self._blips = blips
        self._reads = 0

    def poll_events(self, stack_name: str, since: datetime) -> list:
        return []

    def stack_status_checked(self, stack_name: str) -> str:
        self._reads += 1
        if self._reads <= self._blips:
            raise RuntimeError("Throttling: Rate exceeded")
        return "CREATE_COMPLETE"


def test_wait_stack_settles_tolerates_transient_read_errors_then_settles() -> None:
    # A non-terminal read error (throttle) must NOT fail the wait on the first blip:
    # it is tolerated for a few consecutive polls (< _MAX_STATE_READ_FAILURES), and if
    # the stack then reads a terminal state the wait settles normally.
    from dsql_migrator.core.cdc_deployer import _StageDriver, _wait_stack_settles
    from dsql_migrator.core.job_manager import JobManager

    settled: dict = {}
    manager = JobManager()

    def work(handle) -> None:
        driver = _StageDriver(
            handle,
            stages=(("stack_create", "Creating"),),
            on_log=lambda ts, msg: None,
            sleep=lambda _interval: None,
        )
        settled["status"] = _wait_stack_settles(
            _FlakyReadDeployer(blips=2),  # 2 transient blips < the 5-failure budget
            "mysql-dsql-cdc-stack",
            driver=driver,
            since=datetime.now(timezone.utc),
            timeout=10_000.0,
            interval=1.0,
        )

    job_id = manager.submit(work)
    assert manager.wait(job_id, timeout=5.0)
    assert settled["status"] == "CREATE_COMPLETE"
    assert manager.get_error(job_id) is None
    manager.shutdown()


def test_seeder_eni_count_counts_lambda_enis_on_the_connector_sg() -> None:
    """Resolve ConnectorSecurityGroup from the stack, count its lambda ENIs.

    This is what lets the delete wait report the seeder-ENI reclamation CloudFormation
    is silent about.
    """
    client = _FakeClient(
        {
            "describe_stack_resources": {
                "StackResources": [
                    {
                        "LogicalResourceId": "ConnectorSecurityGroup",
                        "ResourceType": "AWS::EC2::SecurityGroup",
                        "PhysicalResourceId": "sg-xyz",
                        "ResourceStatus": "DELETE_IN_PROGRESS",
                    },
                ]
            },
            "describe_network_interfaces": {
                "NetworkInterfaces": [
                    {"NetworkInterfaceId": "eni-1"},
                    {"NetworkInterfaceId": "eni-2"},
                ]
            },
        }
    )
    assert _dep(client).seeder_eni_count("mysql-dsql-cdc-stack") == 2
    # The ENI read is scoped to the SG AND to lambda interfaces only.
    dni = next(c for c in client.calls if c[0] == "describe_network_interfaces")
    filters = {f["Name"]: f["Values"] for f in dni[1]["Filters"]}
    assert filters["group-id"] == ["sg-xyz"]
    assert filters["interface-type"] == ["lambda"]


def test_seeder_eni_count_is_zero_once_reclaimed() -> None:
    client = _FakeClient(
        {
            "describe_stack_resources": {
                "StackResources": [
                    {
                        "LogicalResourceId": "ConnectorSecurityGroup",
                        "ResourceType": "AWS::EC2::SecurityGroup",
                        "PhysicalResourceId": "sg-xyz",
                        "ResourceStatus": "DELETE_IN_PROGRESS",
                    },
                ]
            },
            "describe_network_interfaces": {"NetworkInterfaces": []},
        }
    )
    assert _dep(client).seeder_eni_count("mysql-dsql-cdc-stack") == 0


def test_seeder_eni_count_is_none_when_sg_unresolved() -> None:
    # No ConnectorSecurityGroup in the stack (or stack gone) -> unknown, not 0, so the
    # wait loop does not mistake "can't tell" for "released".
    client = _FakeClient({"describe_stack_resources": {"StackResources": []}})
    assert _dep(client).seeder_eni_count("mysql-dsql-cdc-stack") is None


def test_seeder_eni_count_is_none_on_read_error() -> None:
    client = _FakeClient(
        {},
        raise_on={"describe_stack_resources": RuntimeError("throttled")},
    )
    assert _dep(client).seeder_eni_count("mysql-dsql-cdc-stack") is None


def test_the_wait_deadline_helpers_actually_fire() -> None:
    """The deadline is the ONLY thing that can end a wedged CDC wait, so it must fire.

    Both CDC wait loops heartbeat every poll, which deliberately defeats the JobManager
    stall watchdog -- so nothing else would ever end a wait whose stack never settles.
    Yet no test in the suite crosses a deadline (they use `delete_timeout_seconds=1e9`,
    `timeout=10_000.0`, or fakes that settle first), and these two helpers had NO direct
    test at all. A sign or units error in them would ship green and produce a job that
    never ends.
    """
    import time

    from dsql_migrator.core.cdc_deployer import _deadline_passed, _monotonic_deadline

    assert _deadline_passed(_monotonic_deadline(0.0)) is True
    assert _deadline_passed(_monotonic_deadline(-5.0)) is True     # already past
    assert _deadline_passed(_monotonic_deadline(60.0)) is False    # plenty of budget
    # And it is a WALL-CLOCK deadline: it flips once real time passes it.
    deadline = _monotonic_deadline(0.05)
    assert _deadline_passed(deadline) is False
    time.sleep(0.08)
    assert _deadline_passed(deadline) is True


def test_the_create_duration_estimate_matches_what_the_run_takes() -> None:
    """A 3x-5x over-estimate is not a harmless margin.

    "~15-20 min" dated from when this provisioned a PROVISIONED MSK cluster. With MSK
    Serverless two real runs finished in 3m34s and 4m07s -- so the operator was told to expect
    15-20 minutes for a ~4-minute job, left the screen, and the deploy that needs them to
    press "Start CDC" next sat idle. Phrased as a typical, not a promise.
    """
    import inspect

    import dsql_migrator.core.cdc_deployer as deployer

    labels = dict(deployer.CDC_INFRA_STAGES)
    create = labels["stack_create"]
    assert "15-20" not in create and "15–20" not in create, create
    assert "2–5 minutes" in create, create

    src = inspect.getsource(deployer)
    assert "this provisions MSK (~15-20 min)" not in src, (
        "the submitted-stack log line still carries the stale estimate"
    )
    # And the phrasing must not promise: a different region/VPC can be slower.
    assert "This usually takes {CDC_DEPLOY_TIME}." in src, src


def test_no_user_visible_copy_still_promises_a_15_20_minute_create() -> None:
    # The same stale figure appeared in three places the operator reads; a fix to one of them
    # only moves the surprise.
    import pathlib
    import re

    root = pathlib.Path(__file__).resolve().parents[1] / "src" / "dsql_migrator"
    offenders: list[str] = []
    for path in root.rglob("*.py"):
        for number, line in enumerate(
            path.read_text(encoding="utf-8").splitlines(), start=1
        ):
            stripped = line.lstrip()
            if stripped.startswith("#"):
                continue  # a comment is not shown to the operator
            if re.search(r'"[^"]*(?:10|15)[-–](?:15|20) ?min', line):
                offenders.append(f"{path.relative_to(root)}:{number}: {stripped[:90]}")
    assert not offenders, "stale create estimate in operator-visible copy:\n" + "\n".join(
        offenders
    )
