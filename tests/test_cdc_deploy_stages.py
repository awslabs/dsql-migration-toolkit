# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Unit tests for the CDC lifecycle orchestration stage progressions.

Drives the four JobManager work functions -- run_cdc_infra_deploy / run_cdc_start
/ run_cdc_stop / run_cdc_delete -- with a fake CdcStackDeployer and a fake
JobHandle over a real MigrationJob. No AWS, no real sleeps.
"""

from __future__ import annotations

from pathlib import Path

import pytest

from _fake_rds import serve

from dsql_migrator.core.cdc import (
    DebeziumSourceConfig,
    SinkConnectorConfig,
    build_cdc_infra_params,
    build_cdc_stack_params,
)
from dsql_migrator.core.cdc_deployer import (
    CDC_DELETE_STAGES,
    CDC_INFRA_STAGES,
    CDC_START_STAGES,
    CDC_STOP_STAGES,
    CdcDeployError,
    CdcStackDiscovery,
    _MAX_STATE_READ_FAILURES,
    _wait_connector_running,
    run_cdc_delete,
    run_cdc_infra_deploy,
    run_cdc_start,
    run_cdc_stop,
)
from dsql_migrator.core.cdc_stack_deployer import _parse_unsupported_azs
from dsql_migrator.core.secrets import SecretProvisionError
from dsql_migrator.core.models import MigrationJob

STACK = "mysql-dsql-cdc-stack"
SRC = f"{STACK}-debezium-source"
SINK = f"{STACK}-dsql-sink"


class _FakeHandle:
    """Minimal JobHandle: applies mutators to a real MigrationJob; cancel flag."""

    def __init__(self, *, cancelled: bool = False):
        self.job = MigrationJob(job_id="DEPLOY1")
        self._cancelled = cancelled

    @property
    def cancelled(self) -> bool:
        return self._cancelled

    def update(self, mutator) -> None:
        mutator(self.job)


class _FakeDeployer:
    """Fake CdcStackDeployer scripting every lifecycle outcome.

    Records calls (``self.calls``) and the parameter overrides each update/create
    received (``self.updates`` / ``self.created``) so tests can assert the
    two-pass Start sends the right DeploySink / MskBootstrapServers values.
    """

    def __init__(
        self,
        *,
        # discover_stack / describe_stack_or_none
        discover_error: Exception | None = None,
        discovery_params: dict | None = None,
        discovery_status: str = "UPDATE_COMPLETE",
        existing: CdcStackDiscovery | None = "absent",  # type: ignore[assignment]
        # submit_update
        update_changed: bool = True,
        update_error: Exception | None = None,
        # create / delete
        create_error: Exception | None = None,
        # stack status polling: a list consumed left-to-right (last value sticks)
        stack_statuses=("UPDATE_COMPLETE",),
        # connector_state: name -> list of states (last sticks)
        connector_states=None,
        # connector_log_tail: name -> worker-log text (for failure diagnosis)
        connector_logs=None,
        # bootstrap
        cluster_arn: str | None = "arn:msk",
        bootstrap: str = "b-1:9098",
        bootstrap_error: Exception | None = None,
        # poll_events: list of (logical_id, status, reason) emitted once
        events=None,
        # find_unsupported_azs: AZ names MSK rejected (reactive-retry trigger)
        unsupported_azs=None,
        # seeder_eni_count: list of counts consumed left-to-right (last sticks); the
        # delete wait logs the seeder-ENI reclamation from these.
        seeder_eni_counts=None,
    ):
        self._discover_error = discover_error
        self._discovery_params = discovery_params or {}
        self._discovery_status = discovery_status
        # "absent" sentinel -> describe_stack_or_none returns None
        self._existing = existing
        self._update_changed = update_changed
        self._update_error = update_error
        self._create_error = create_error
        self._stack_statuses = list(stack_statuses)
        self._connector_states = connector_states or {}
        self._connector_logs = connector_logs or {}
        self._cluster_arn = cluster_arn
        self._bootstrap = bootstrap
        self._bootstrap_error = bootstrap_error
        self._events = list(events or [])
        self._events_emitted = False
        self._unsupported_azs = set(unsupported_azs or set())
        self._seeder_eni_counts = list(seeder_eni_counts or [])
        self.calls: list[str] = []
        self.updates: list[list[tuple[str, str]]] = []
        # The template_body each update received (None: UsePreviousTemplate).
        self.template_bodies: list = []
        self.created: list[tuple[str, list[tuple[str, str]]]] = []

    # The in-process External seed reads the deployer's region.
    region = "us-east-1"

    def discover_stack(self, stack_name):
        self.calls.append("discover_stack")
        if self._discover_error:
            raise self._discover_error
        return CdcStackDiscovery(
            stack_status=self._discovery_status,
            current_parameters=dict(self._discovery_params),
            is_stable=True,
        )

    def describe_stack_or_none(self, stack_name):
        self.calls.append("describe_stack_or_none")
        if self._existing == "absent":
            return None
        return self._existing

    def create_stack(self, stack_name, template_body, parameters):
        self.calls.append("create_stack")
        if self._create_error:
            raise self._create_error
        self.created.append((stack_name, list(parameters)))

    def delete_stack(self, stack_name):
        self.calls.append("delete_stack")

    def find_unsupported_azs(self, stack_name):
        self.calls.append("find_unsupported_azs")
        return set(self._unsupported_azs)

    def get_stack_output(self, stack_name, key):
        self.calls.append("get_stack_output")
        return self._cluster_arn

    def get_bootstrap_brokers(self, cluster_arn):
        self.calls.append("get_bootstrap_brokers")
        if self._bootstrap_error:
            raise self._bootstrap_error
        return self._bootstrap

    def submit_update(self, stack_name, overrides, *, template_body=None):
        self.calls.append("submit_update")
        self.updates.append(list(overrides))
        self.template_bodies.append(template_body)
        if self._update_error:
            raise self._update_error
        return self._update_changed

    def poll_events(self, stack_name, since):
        if self._events_emitted or not self._events:
            return []
        self._events_emitted = True
        # Mirror the real deployer's "<res> <state> — <reason>" formatting.
        out = []
        for res, state, reason in self._events:
            msg = f"{res} {state}" + (f" — {reason}" if reason else "")
            out.append((since, msg))
        return out

    def stack_status(self, stack_name):
        if len(self._stack_statuses) > 1:
            return self._stack_statuses.pop(0)
        return self._stack_statuses[0]

    def stack_status_checked(self, stack_name):
        # The raising variant _wait_stack_settles now uses. This fake never simulates
        # a read error, so it just mirrors the best-effort sequence (a read error is
        # exercised by a dedicated fake in test_cdc_deployer.py).
        return self.stack_status(stack_name)

    def seeder_eni_count(self, stack_name):
        # Default: unknown (None) so the delete wait logs no ENI line unless a test
        # opts in by setting self._seeder_eni_counts to a drainable sequence.
        seq = getattr(self, "_seeder_eni_counts", None)
        if not seq:
            return None
        return seq.pop(0) if len(seq) > 1 else seq[0]

    def connector_state(self, connector_name):
        seq = self._connector_states.get(connector_name)
        if not seq:
            return "RUNNING"
        return seq.pop(0) if len(seq) > 1 else seq[0]

    def connector_log_tail(self, stack_name, connector_name, *, limit=400, since=None):
        return self._connector_logs.get(connector_name, "")


def _start_params():
    src = DebeziumSourceConfig(name="mysql-source", table_include_list=["cdc_demo.orders"])
    sink = SinkConnectorConfig(name="mysql-sink", topics=["cdc_demo.orders"], dlq_topic="dsql-sink-dlq")
    return build_cdc_stack_params(src, sink, target_endpoint="ep.on.aws")


def _infra_params():
    src = DebeziumSourceConfig(name="mysql-source", table_include_list=["cdc_demo.orders"])
    sink = SinkConnectorConfig(name="mysql-sink", topics=["cdc_demo.orders"], dlq_topic="dsql-sink-dlq")
    return build_cdc_infra_params(
        src, sink,
        vpc_id="vpc-1", connector_subnet_ids="subnet-a,subnet-b",
        plugin_bucket_arn="arn:aws:s3:::b", debezium_plugin_s3_key="deb.zip",
        dsql_sink_plugin_s3_key="sink.jar", source_db_hostname="db.host",
        source_secret_arn="arn:sec", source_secret_name="my/secret",
        dsql_cluster_arn="arn:dsql", target_endpoint="ep.on.aws",
    )


def _statuses(handle):
    return {c.chunk_id: c.status for c in handle.job.chunks}


def _logs():
    captured: list[str] = []
    return captured, (lambda ts, msg: captured.append(msg))


# The SHA-256 of b"" -- the content of the size-0 artifact temp files (see _run_infra).
_EMPTY_SHA256 = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"


class _FakeS3:
    """Fake S3 for the infra-deploy bucket+upload stages (always 'exists', skip)."""

    def __init__(self, *, fail_create=None, absent: bool = False):
        self._fail_create = fail_create
        self._absent = absent
        self.calls: list[str] = []
        # (method, Key) for the plugin-upload assertions. `calls` stays
        # method-name-only so every existing assertion on it is untouched.
        self.keys: list[tuple[str, str]] = []

    def head_bucket(self, **kw):
        self.calls.append("head_bucket")
        return {}  # exists → no create

    def create_bucket(self, **kw):
        self.calls.append("create_bucket")
        if self._fail_create:
            raise RuntimeError(self._fail_create)
        return {}

    def head_object(self, **kw):
        self.calls.append("head_object")
        self.keys.append(("head_object", kw["Key"]))
        if self._absent:
            # A fresh bucket: nothing is up there, so the PUT path runs. Without this
            # the size-0 temp files always "match" and put_object is never called, so a
            # put-based key-set assertion would be vacuously empty for both engines.
            raise RuntimeError("absent")
        # Report a matching object so upload is skipped (no real file needed): the size-0
        # temp files and the SHA-256 of b"" that upload_plugin stamps on every object (G21:
        # a size match with a composite ETag alone no longer proves the content).
        return {"ContentLength": 0, "ETag": '"x-1"', "Metadata": {"sha256": _EMPTY_SHA256}}

    def put_object(self, **kw):
        self.calls.append("put_object")
        self.keys.append(("put_object", kw["Key"]))
        return {}


class _FakeSts:
    def get_caller_identity(self):
        return {"Account": "123456789012"}


def _run_infra(handle, deployer, on_log, *, s3_client=None, **kw):
    """Drive run_cdc_infra_deploy with injected fake S3/STS clients.

    Patches s3_provision._artifact_paths to three real temp files (upload_plugin
    requires the local file to exist); the fake S3 reports a size-0 object carrying
    their SHA-256 so the actual upload is skipped.
    """
    import tempfile

    import dsql_migrator.core.s3_provision as s3p

    orig = s3p._artifact_paths
    with tempfile.TemporaryDirectory() as d:
        deb = Path(d) / "debezium-mysql-plugin.zip"
        deb_pg = Path(d) / "debezium-postgres-plugin.zip"
        sink = Path(d) / "dsql-sink-connector.zip"
        seeder = Path(d) / "offset-seeder-lambda.zip"
        deb.write_bytes(b"")  # size 0 → matches the fake head_object skip
        deb_pg.write_bytes(b"")
        sink.write_bytes(b"")
        seeder.write_bytes(b"")
        s3p._artifact_paths = lambda: (deb, deb_pg, sink, seeder)
        try:
            run_cdc_infra_deploy(
                handle, deployer=deployer, on_log=on_log,
                region="us-east-1",
                s3_client=s3_client if s3_client is not None else _FakeS3(),
                sts_client=_FakeSts(),
                sleep=lambda _s: None, **kw,
            )
        finally:
            s3p._artifact_paths = orig


# ---------------------------------------------------------------------------
# run_cdc_infra_deploy
# ---------------------------------------------------------------------------


def test_infra_deploy_happy_path() -> None:
    handle = _FakeHandle()
    logs, on_log = _logs()
    deployer = _FakeDeployer(stack_statuses=("CREATE_IN_PROGRESS", "CREATE_COMPLETE"))
    _run_infra(
        handle, deployer, on_log,
        stack_name=STACK, template_body="T", params=_infra_params(),
        create_timeout_seconds=5.0, poll_interval_seconds=0.0,
    )
    assert all(s == "DONE" for s in _statuses(handle).values())
    assert "create_stack" in deployer.calls
    # created with the full infra param set including the no-connectors pins;
    # plugin params were patched from the (fake) upload.
    _, params = deployer.created[0]
    pdict = dict(params)
    assert pdict["MskBootstrapServers"] == ""
    assert pdict["DeploySink"] == "false"
    assert pdict["VpcId"] == "vpc-1"
    assert pdict["PluginBucketArn"].startswith("arn:aws:s3:::mysql-dsql-migrator-plugins-")
    assert pdict["DebeziumPluginS3Key"].endswith("debezium-mysql-plugin.zip")


def test_infra_deploy_refuses_existing_stack() -> None:
    handle = _FakeHandle()
    _, on_log = _logs()
    existing = CdcStackDiscovery("CREATE_COMPLETE", {}, True)
    deployer = _FakeDeployer(existing=existing)
    with pytest.raises(CdcDeployError) as exc:
        _run_infra(
            handle, deployer, on_log,
            stack_name=STACK, template_body="T", params=_infra_params(),
        )
    assert "already exists" in str(exc.value)
    assert "create_stack" not in deployer.calls
    assert _statuses(handle)["check_existing"] == "IN_PROGRESS"


def test_infra_deploy_refuses_rollback_complete() -> None:
    handle = _FakeHandle()
    _, on_log = _logs()
    existing = CdcStackDiscovery("ROLLBACK_COMPLETE", {}, False)
    deployer = _FakeDeployer(existing=existing)
    with pytest.raises(CdcDeployError) as exc:
        _run_infra(
            handle, deployer, on_log,
            stack_name=STACK, template_body="T", params=_infra_params(),
        )
    assert "Delete" in str(exc.value)


def test_infra_deploy_over_an_update_that_was_not_undone_does_not_say_delete_first() -> None:
    # That stack is whole: Start CDC finishes the rollback, and Delete loses its position.
    deployer = _FakeDeployer(existing=CdcStackDiscovery("UPDATE_ROLLBACK_FAILED", {}, False))
    with pytest.raises(CdcDeployError, match="already exists.*Use Start CDC") as exc:
        _run_infra(
            _FakeHandle(), deployer, _logs()[1],
            stack_name=STACK, template_body="T", params=_infra_params(),
        )
    assert "failed creation" not in str(exc.value)


def test_infra_deploy_create_rollback_fails_stage() -> None:
    handle = _FakeHandle()
    _, on_log = _logs()
    deployer = _FakeDeployer(stack_statuses=("CREATE_IN_PROGRESS", "ROLLBACK_COMPLETE"))
    with pytest.raises(CdcDeployError):
        _run_infra(
            handle, deployer, on_log,
            stack_name=STACK, template_body="T", params=_infra_params(),
            create_timeout_seconds=5.0, poll_interval_seconds=0.0,
        )
    assert _statuses(handle)["stack_create"] == "FAILED"


@pytest.mark.parametrize(
    "reason,expected",
    [
        (
            "Resource handler returned message: unsupported availability zones: "
            "[ap-northeast-2d]",
            {"ap-northeast-2d"},
        ),
        (
            "unsupported availability zones: [ap-northeast-2d, ap-northeast-2c]",
            {"ap-northeast-2d", "ap-northeast-2c"},
        ),
        ("Unsupported Availability Zone: [us-east-1e]", {"us-east-1e"}),
        ("Some unrelated failure reason", set()),
        ("", set()),
    ],
)
def test_parse_unsupported_azs(reason, expected) -> None:
    assert _parse_unsupported_azs(reason) == expected


class _FakeEc2ForRetry:
    """Fake EC2 for the reactive-retry subnet re-selection (3 NAT AZs)."""

    def describe_subnets(self, **kw):
        return {
            "Subnets": [
                {"SubnetId": "subnet-x", "AvailabilityZone": "us-east-1a"},
                {"SubnetId": "subnet-y", "AvailabilityZone": "us-east-1b"},
                {"SubnetId": "subnet-d", "AvailabilityZone": "us-east-1d"},
            ]
        }

    def describe_route_tables(self, **kw):
        return {
            "RouteTables": [
                {
                    "Associations": [{"Main": True}],
                    "Routes": [
                        {"DestinationCidrBlock": "0.0.0.0/0", "NatGatewayId": "nat-1"}
                    ],
                }
            ]
        }


def test_infra_deploy_retries_excluding_unsupported_az() -> None:
    # First create rolls back with an unsupported-AZ reason; the deploy deletes
    # the stack, re-selects subnets excluding that AZ, and the retry succeeds.
    handle = _FakeHandle()
    logs, on_log = _logs()
    deployer = _FakeDeployer(
        stack_statuses=("ROLLBACK_COMPLETE", None, "CREATE_COMPLETE"),
        unsupported_azs={"us-east-1d"},
    )
    _run_infra(
        handle, deployer, on_log,
        stack_name=STACK, template_body="T", params=_infra_params(),
        ec2_client=_FakeEc2ForRetry(),
        create_timeout_seconds=5.0, poll_interval_seconds=0.0,
        delete_timeout_seconds=5.0,
    )
    assert all(s == "DONE" for s in _statuses(handle).values())
    # Two create attempts, with a delete in between.
    assert deployer.calls.count("create_stack") == 2
    assert "delete_stack" in deployer.calls
    # The retry re-selected subnets across the two supported AZs (d excluded).
    _, retried = deployer.created[1]
    assert dict(retried)["ConnectorSubnetIds"] == "subnet-x,subnet-y"
    assert any("does not support" in m for m in logs)


def _run_infra_with_login(monkeypatch, deployer, *, save=None, reserve=None, **kw):
    """Deploy with a typed source login. ``deployer.calls`` gets the writes to the tool's own
    secret in their order; the parameters ask for its ARN."""
    from dsql_migrator.config import SecretValue
    from dsql_migrator.core import secrets

    def _ensure(**k):
        if reserve is not None:
            raise reserve
        assert k["kms_key_id"] == "alias/key"
        deployer.calls.append(("reserve", k["stack_name"], k["username"], k["password"]))
        return "arn:own"

    def _update(**k):
        deployer.calls.append(("save", k["stack_name"], k["username"], k["password"]))
        if isinstance(save, Exception):
            raise save
        return save is None

    monkeypatch.setattr(secrets, "ensure_source_secret", _ensure)
    monkeypatch.setattr(secrets, "update_source_secret", _update)
    handle, (logs, on_log) = _FakeHandle(), _logs()
    base = _infra_params()
    params = base.model_copy(update={"filled": [
        *((k, v) for k, v in base.filled if k != "SourceSecretArn"), ("SourceSecretArn", "")]})
    try:
        _run_infra(
            handle, deployer, on_log, stack_name=STACK, template_body="T", params=params,
            source_login=("app", SecretValue("pw-typed")), secret_kms_key_id="alias/key",
            create_timeout_seconds=5.0, poll_interval_seconds=0.0, **kw,
        )
        error = None
    except CdcDeployError as exc:
        error = str(exc)
    return error, logs


_RESERVED, _SAVED = ("reserve", STACK, "", ""), ("save", STACK, "app", "pw-typed")


def _writes(deployer):
    return [c for c in deployer.calls if c == "create_stack" or isinstance(c, tuple)]


def test_a_deploy_writes_the_login_only_after_it_created_the_stack(monkeypatch) -> None:
    deployer = _FakeDeployer(stack_statuses=("CREATE_IN_PROGRESS", "CREATE_COMPLETE"))
    error, logs = _run_infra_with_login(monkeypatch, deployer)
    assert error is None and _writes(deployer) == [_RESERVED, "create_stack", _SAVED]
    assert dict(deployer.created[0][1])["SourceSecretArn"] == "arn:own"
    assert "pw-typed" not in str(logs)


@pytest.mark.parametrize("existing, create_error, writes", [
    # A stack with this name reads the secret from its own host.
    (CdcStackDiscovery("CREATE_COMPLETE", {}, True), None, []),
    # ...also one that another deployment created since the check.
    (None, CdcDeployError("cdc-stack 's' already exists."), [_RESERVED, "create_stack"]),
])
def test_a_deploy_over_another_stack_never_writes_the_login(
    monkeypatch, existing, create_error, writes
) -> None:
    deployer = _FakeDeployer(existing=existing, create_error=create_error)
    error, _logs_ = _run_infra_with_login(monkeypatch, deployer)
    assert "already exists" in error and _writes(deployer) == writes


def test_a_deploy_that_creates_the_stack_again_writes_the_login_again(monkeypatch) -> None:
    deployer = _FakeDeployer(
        stack_statuses=("ROLLBACK_COMPLETE", None, "CREATE_COMPLETE"),
        unsupported_azs={"us-east-1d"},
    )
    error, _logs_ = _run_infra_with_login(
        monkeypatch, deployer, ec2_client=_FakeEc2ForRetry(), delete_timeout_seconds=5.0)
    assert error is None and _writes(deployer) == [
        _RESERVED, "create_stack", _SAVED, "create_stack", _SAVED]


@pytest.mark.parametrize("save", [False, SecretProvisionError("access denied.")])
def test_a_login_that_could_not_be_saved_is_said_and_the_deploy_goes_on(
    monkeypatch, save
) -> None:
    deployer = _FakeDeployer(stack_statuses=("CREATE_IN_PROGRESS", "CREATE_COMPLETE"))
    error, logs = _run_infra_with_login(monkeypatch, deployer, save=save)
    said = next(line for line in map(str, logs) if "WARNING" in line)
    assert error is None and "were not saved for CDC" in said and ".." not in said
    assert "test the source connection on the Connect step" in said and "pw-typed" not in said


def test_a_deploy_whose_secret_cannot_be_created_creates_no_stack(monkeypatch) -> None:
    deployer = _FakeDeployer()
    error, _logs_ = _run_infra_with_login(
        monkeypatch, deployer, reserve=SecretProvisionError("Could not create the source secret"))
    assert error == "Could not create the source secret" and "create_stack" not in deployer.calls


def test_infra_deploy_gives_up_when_exclusion_leaves_one_az() -> None:
    # Only two NAT AZs and MSK rejects one → re-select can't reach >=2 → fail.
    class _TwoAzEc2(_FakeEc2ForRetry):
        def describe_subnets(self, **kw):
            return {
                "Subnets": [
                    {"SubnetId": "subnet-x", "AvailabilityZone": "us-east-1a"},
                    {"SubnetId": "subnet-d", "AvailabilityZone": "us-east-1d"},
                ]
            }

    handle = _FakeHandle()
    _, on_log = _logs()
    deployer = _FakeDeployer(
        stack_statuses=("ROLLBACK_COMPLETE", None),
        unsupported_azs={"us-east-1d"},
    )
    with pytest.raises(CdcDeployError) as exc:
        _run_infra(
            handle, deployer, on_log,
            stack_name=STACK, template_body="T", params=_infra_params(),
            ec2_client=_TwoAzEc2(),
            create_timeout_seconds=5.0, poll_interval_seconds=0.0,
            delete_timeout_seconds=5.0,
        )
    assert "us-east-1d" in str(exc.value)
    assert _statuses(handle)["stack_create"] == "FAILED"


def test_infra_deploy_runs_upload_stages_first() -> None:
    handle = _FakeHandle()
    _, on_log = _logs()
    deployer = _FakeDeployer(stack_statuses=("CREATE_IN_PROGRESS", "CREATE_COMPLETE"))
    _run_infra(
        handle, deployer, on_log,
        stack_name=STACK, template_body="T", params=_infra_params(),
        create_timeout_seconds=5.0, poll_interval_seconds=0.0,
    )
    statuses = _statuses(handle)
    assert statuses["ensure_bucket"] == "DONE"
    assert statuses["upload_plugins"] == "DONE"


def test_infra_deploy_no_region_fails_bucket_stage() -> None:
    handle = _FakeHandle()
    _, on_log = _logs()
    deployer = _FakeDeployer()
    with pytest.raises(CdcDeployError) as exc:
        run_cdc_infra_deploy(
            handle, stack_name=STACK, template_body="T", params=_infra_params(),
            deployer=deployer, on_log=on_log, sleep=lambda _s: None,
            region=None,
        )
    assert "region" in str(exc.value).lower()
    assert _statuses(handle)["ensure_bucket"] == "IN_PROGRESS"


# ---------------------------------------------------------------------------
# run_cdc_start (two-pass)
# ---------------------------------------------------------------------------


def _run_start(handle, deployer, logs=None):
    captured = logs if logs is not None else []
    run_cdc_start(
        handle, stack_name=STACK, params=_start_params(), deployer=deployer,
        on_log=lambda ts, msg: captured.append(msg), sleep=lambda _s: None,
        connector_timeout_seconds=5.0, poll_interval_seconds=0.0,
    )
    return captured


def test_start_happy_path_single_pass() -> None:
    handle = _FakeHandle()
    # Neither connector running yet, then each reaches RUNNING.
    deployer = _FakeDeployer(
        connector_states={SRC: ["CREATING", "RUNNING"], SINK: ["CREATING", "RUNNING"]}
    )
    _run_start(handle, deployer)
    assert all(s == "DONE" for s in _statuses(handle).values())
    # ONE update creates BOTH connectors: bootstrap + DeploySink=true. The stack's
    # CdcStartPrepResource pre-creates the topics so source + sink deploy in parallel
    # (no source-then-sink two-pass).
    assert len(deployer.updates) == 1
    only = dict(deployer.updates[0])
    assert only["MskBootstrapServers"] == "b-1:9098"
    assert only["DeploySink"] == "true"


def _connector_overrides() -> dict:
    """The connector-config params (TableIncludeList/SinkTopics/...) for the start
    params -- i.e. what the deployed stack must already carry to count as
    'unchanged'."""
    params = _start_params()
    return {
        k: v
        for k, v in params.filled
        if k not in {"MskBootstrapServers", "DeploySink"}
    }


# ---------------------------------------------------------------------------
# run_cdc_start — SeedMode=External (Lambda-free in-process seed)
# ---------------------------------------------------------------------------


def _run_start_external(handle, deployer, seed_calls, logs=None):
    """Run start in External mode with an injected seed_fn that records its call."""
    def _seed_fn(**kwargs):
        seed_calls.append(kwargs)
        return "true"

    captured = logs if logs is not None else []
    run_cdc_start(
        handle, stack_name=STACK, params=_start_params(), deployer=deployer,
        on_log=lambda ts, msg: captured.append(msg), sleep=lambda _s: None,
        connector_timeout_seconds=5.0, poll_interval_seconds=0.0,
        seed_mode="external", seed_fn=_seed_fn,
    )
    return captured


def test_start_external_seeds_before_submit_and_appends_seedmode() -> None:
    handle = _FakeHandle()
    deployer = _FakeDeployer(
        connector_states={SRC: ["CREATING", "RUNNING"], SINK: ["CREATING", "RUNNING"]}
    )
    seed_calls: list[dict] = []
    _run_start_external(handle, deployer, seed_calls)
    assert all(s == "DONE" for s in _statuses(handle).values())
    # The in-process seed ran exactly once, BEFORE the single connector-creating
    # update (fake records order via deployer.calls: seed is not a deployer call, so
    # assert the seed happened and the update carries the CAPITALIZED SeedMode token
    # the template's AllowedValues ["Lambda","External"] require -- real CFN
    # validates case-sensitively, so this must be "External", not "external").
    assert len(seed_calls) == 1
    assert len(deployer.updates) == 1
    only = dict(deployer.updates[0])
    assert only["SeedMode"] == "External"
    assert only["MskBootstrapServers"] == "b-1:9098"
    # The seed used the fetched bootstrap + the fixed offset topic name.
    call = seed_calls[0]
    assert call["bootstrap"] == "b-1:9098"
    assert call["offset_topic"] == f"{STACK}-debezium-source-offsets"
    assert call["connector_name"] == SRC


def test_start_default_lambda_does_not_seed_or_set_seedmode() -> None:
    handle = _FakeHandle()
    deployer = _FakeDeployer(
        connector_states={SRC: ["CREATING", "RUNNING"], SINK: ["CREATING", "RUNNING"]}
    )
    seed_calls: list[dict] = []

    def _seed_fn(**kwargs):
        seed_calls.append(kwargs)
        return "true"

    # Default seed_mode='lambda': the seed_fn must never be called and SeedMode must
    # NOT appear in the update (the template keeps its Default=Lambda).
    run_cdc_start(
        handle, stack_name=STACK, params=_start_params(), deployer=deployer,
        on_log=lambda ts, msg: None, sleep=lambda _s: None,
        connector_timeout_seconds=5.0, poll_interval_seconds=0.0,
        seed_fn=_seed_fn,
    )
    assert seed_calls == []
    only = dict(deployer.updates[0])
    assert "SeedMode" not in only


def test_start_external_fastpath_both_running_skips_seed() -> None:
    handle = _FakeHandle()
    # Both connectors RUNNING with matching config -> the whole else branch is
    # skipped, so the in-process seed must NOT run (quota-safe idempotent no-op).
    deployer = _FakeDeployer(
        connector_states={SRC: ["RUNNING"], SINK: ["RUNNING"]},
        discovery_params=_connector_overrides(),
    )
    seed_calls: list[dict] = []
    _run_start_external(handle, deployer, seed_calls)
    assert deployer.updates == []
    assert seed_calls == []  # seed skipped along with the update


def test_start_external_seed_failure_raises_before_submit() -> None:
    handle = _FakeHandle()
    deployer = _FakeDeployer(
        connector_states={SRC: ["CREATING", "RUNNING"], SINK: ["CREATING", "RUNNING"]}
    )

    def _boom(**kwargs):
        raise RuntimeError("cluster unreachable")

    with pytest.raises(CdcDeployError) as exc:
        run_cdc_start(
            handle, stack_name=STACK, params=_start_params(), deployer=deployer,
            on_log=lambda ts, msg: None, sleep=lambda _s: None,
            connector_timeout_seconds=5.0, poll_interval_seconds=0.0,
            seed_mode="external", seed_fn=_boom,
        )
    # Fails loudly and NO connector-creating update was submitted (no silent gap).
    assert "No connectors were created" in str(exc.value)
    assert deployer.updates == []


def test_start_idempotent_both_running_same_config_skips_updates() -> None:
    handle = _FakeHandle()
    # Both connectors RUNNING AND the deployed config matches the request -> skip.
    deployer = _FakeDeployer(
        connector_states={SRC: ["RUNNING"], SINK: ["RUNNING"]},
        discovery_params=_connector_overrides(),
    )
    logs = _run_start(handle, deployer)
    assert all(s == "DONE" for s in _statuses(handle).values())
    assert deployer.updates == []
    assert any("already RUNNING with the requested configuration" in m for m in logs)


def test_start_running_but_config_changed_updates_connectors() -> None:
    handle = _FakeHandle()
    # Both connectors RUNNING but the deployed table set DIFFERS from the request
    # -> the connectors MUST be updated (not skipped) so the new tables replicate.
    deployer = _FakeDeployer(
        connector_states={SRC: ["RUNNING"], SINK: ["RUNNING"]},
        discovery_params={"TableIncludeList": "cdc_demo.something_else"},
    )
    logs = _run_start(handle, deployer)
    assert all(s == "DONE" for s in _statuses(handle).values())
    assert len(deployer.updates) == 1  # single pass updates both, despite RUNNING
    assert any("configuration changed" in m for m in logs)


def test_start_sink_missing_runs_single_pass() -> None:
    handle = _FakeHandle()
    # Source already up (matching config) but sink missing -> NOT both RUNNING, so
    # the single pass runs (reconciling both). One update with DeploySink=true.
    deployer = _FakeDeployer(
        connector_states={SRC: ["RUNNING"], SINK: ["CREATING", "RUNNING"]},
        discovery_params=_connector_overrides(),
    )
    _run_start(handle, deployer)
    assert all(s == "DONE" for s in _statuses(handle).values())
    assert len(deployer.updates) == 1
    assert dict(deployer.updates[0])["DeploySink"] == "true"


def test_start_connector_failed_raises() -> None:
    handle = _FakeHandle()
    deployer = _FakeDeployer(connector_states={SRC: ["FAILED"], SINK: ["RUNNING"]})
    with pytest.raises(CdcDeployError):
        _run_start(handle, deployer)
    # The single connectors_running stage never completes; pipeline stays PENDING.
    assert _statuses(handle)["connectors_running"] != "DONE"


def test_start_rollback_diagnoses_from_real_connector_logs() -> None:
    # A connector CREATE_FAILED rolls the stack back, and the connectors-pass
    # _wait_stack_settles raises BEFORE the per-connector RUNNING-waits run -- so its
    # rollback diagnosis is the only chance to surface the cause. It must scan the REAL
    # connector names' worker logs: a synthetic "src + sink" pseudo-name matched no log
    # stream (connector_log_tail matches by substring), leaving the whole diagnosis dead
    # on this -- the primary -- connector-failure path. A source-unreachable signature
    # in the source connector's log must surface as actionable guidance, not the opaque
    # "Stack operation ended in 'UPDATE_ROLLBACK_COMPLETE'".
    handle = _FakeHandle()
    deployer = _FakeDeployer(
        stack_statuses=("UPDATE_ROLLBACK_COMPLETE",),
        connector_logs={SRC: "com.mysql.cj... Communications link failure"},
    )
    with pytest.raises(CdcDeployError) as exc:
        _run_start(handle, deployer)
    msg = str(exc.value)
    assert "could not reach the source MySQL" in msg  # the diagnosed real cause
    assert "Stack operation ended in" not in msg  # NOT the opaque fallback
    assert _statuses(handle)["pipeline_running"] == "PENDING"


def _watermark():
    from datetime import datetime, timezone

    from dsql_migrator.core.models import Watermark

    return Watermark(
        binlog_file="mysql-bin.000042",
        binlog_position=15324,
        gtid_executed="UUID:1-9",
        snapshot_timestamp=datetime(2026, 6, 27, 12, 0, tzinfo=timezone.utc),
    )


def test_start_passes_watermark_params_on_single_pass() -> None:
    handle = _FakeHandle()
    deployer = _FakeDeployer(
        connector_states={SRC: ["CREATING", "RUNNING"], SINK: ["CREATING", "RUNNING"]}
    )
    captured: list[str] = []
    run_cdc_start(
        handle, stack_name=STACK, params=_start_params(), deployer=deployer,
        on_log=lambda ts, msg: captured.append(msg), sleep=lambda _s: None,
        watermark=_watermark(), template_body="BUNDLED-TEMPLATE",
        connector_timeout_seconds=5.0, poll_interval_seconds=0.0,
    )
    # The single pass carries the watermark coordinates + DeploySink=true, so the
    # in-VPC CdcStartPrepResource seeds the offset and both connectors are created.
    assert len(deployer.updates) == 1
    # ...and the BUNDLED template, never UsePreviousTemplate: that is how a stack deployed
    # by an earlier version gets this version's connector configuration (G19: no
    # gtid.source.excludes ".*") at its next Start, without an infrastructure redeploy.
    assert deployer.template_bodies == ["BUNDLED-TEMPLATE"]
    only = dict(deployer.updates[0])
    assert only["WatermarkBinlogFile"] == "mysql-bin.000042"
    assert only["WatermarkBinlogPos"] == "15324"
    assert only["WatermarkGtids"] == "UUID:1-9"
    assert only["DeploySink"] == "true"
    # Neutral: the seeder may legitimately skip it (no-clobber), so no "gapless" claim.
    offered = [m for m in captured if "Offering CDC start offset" in m]
    # G19: the GTID set offered with the position is named (on a gtid_mode=ON source
    # Debezium starts after it).
    assert offered and (
        "mysql-bin.000042:15324 with GTID set UUID:1-9 (Full Load watermark)" in offered[0]
    )
    assert "not applied if the committed offset is already at/past it" in offered[0]
    assert not any("Seeding gapless" in m for m in captured)


def _manual_seed():
    from datetime import datetime, timezone

    from dsql_migrator.core.cdc import CdcResumePoint, cdc_seed_watermark

    seed, origin = cdc_seed_watermark(
        _watermark(),  # a NEWER job watermark the Manual point must beat
        CdcResumePoint(binlog_file="mysql-bin.000040", binlog_position=4),
        now=datetime(2026, 9, 30, tzinfo=timezone.utc),
    )
    assert origin == "manual"
    return seed


def test_start_passes_a_manual_seed_to_the_lambda_seeder_params() -> None:
    handle = _FakeHandle()
    deployer = _FakeDeployer(
        connector_states={SRC: ["CREATING", "RUNNING"], SINK: ["CREATING", "RUNNING"]}
    )
    captured: list[str] = []
    run_cdc_start(
        handle, stack_name=STACK, params=_start_params(), deployer=deployer,
        on_log=lambda ts, msg: captured.append(msg), sleep=lambda _s: None,
        watermark=_manual_seed(), seed_origin="manual",
        connector_timeout_seconds=5.0, poll_interval_seconds=0.0,
    )
    only = dict(deployer.updates[0])
    assert only["WatermarkBinlogFile"] == "mysql-bin.000040"
    assert only["WatermarkBinlogPos"] == "4"
    assert only["WatermarkGtids"] == ""
    assert any(
        "Offering CDC start offset mysql-bin.000040:4 (Manual start point)" in m
        for m in captured
    )


def test_start_passes_a_manual_seed_to_the_external_seed_fn() -> None:
    handle = _FakeHandle()
    deployer = _FakeDeployer(
        connector_states={SRC: ["CREATING", "RUNNING"], SINK: ["CREATING", "RUNNING"]}
    )
    seed_calls: list[dict] = []

    def _seed_fn(**kwargs):
        seed_calls.append(kwargs)
        return "true"

    run_cdc_start(
        handle, stack_name=STACK, params=_start_params(), deployer=deployer,
        on_log=lambda ts, msg: None, sleep=lambda _s: None,
        watermark=_manual_seed(), seed_origin="manual",
        connector_timeout_seconds=5.0, poll_interval_seconds=0.0,
        seed_mode="external", seed_fn=_seed_fn,
    )
    wm = seed_calls[0]["watermark"]
    assert (wm.binlog_file, wm.binlog_position) == ("mysql-bin.000040", 4)


def test_start_watermark_only_change_does_not_bounce_running_source() -> None:
    # A RUNNING source whose connector config already matches must NOT be torn down
    # just because a watermark is now supplied: the Watermark* params are kept out
    # of the config-changed comparison (a watermark-only change is a create-time
    # seed concern; the seeder's no-clobber guard handles a live connector anyway).
    handle = _FakeHandle()
    deployer = _FakeDeployer(
        connector_states={SRC: ["RUNNING"], SINK: ["RUNNING"]},
        discovery_params=_connector_overrides(),
    )
    captured: list[str] = []
    run_cdc_start(
        handle, stack_name=STACK, params=_start_params(), deployer=deployer,
        on_log=lambda ts, msg: captured.append(msg), sleep=lambda _s: None,
        watermark=_watermark(),
        connector_timeout_seconds=5.0, poll_interval_seconds=0.0,
    )
    # No updates submitted -> the RUNNING source was not rewound by the watermark.
    assert deployer.updates == []
    assert any("already RUNNING with the requested configuration" in m for m in captured)


def _start_with_mode(deployer, *, start_gtid_mode, watermark="default",
                     template_body="BUNDLED-TEMPLATE"):
    captured: list[str] = []
    run_cdc_start(
        _FakeHandle(), stack_name=STACK, params=_start_params(), deployer=deployer,
        on_log=lambda ts, msg: captured.append(msg), sleep=lambda _s: None,
        watermark=_watermark() if watermark == "default" else watermark,
        connector_timeout_seconds=5.0, poll_interval_seconds=0.0,
        start_gtid_mode=start_gtid_mode, template_body=template_body,
    )
    return captured


def test_g20_start_records_the_gtid_mode_it_positions_under() -> None:
    # The GTID check's mode is recorded on the stack (StartGtidMode) by the pass that
    # creates the connectors, so the next Start knows whether this one ran under ON.
    deployer = _FakeDeployer(
        connector_states={SRC: ["CREATING", "RUNNING"], SINK: ["CREATING", "RUNNING"]}
    )
    captured = _start_with_mode(deployer, start_gtid_mode=" on ")
    assert len(deployer.updates) == 1
    only = dict(deployer.updates[0])
    assert only["StartGtidMode"] == "ON"
    assert any(
        "Recording source gtid_mode=ON on the stack (StartGtidMode)" in m for m in captured
    )
    # None (PostgreSQL, live connectors, an unread mode, scripts): nothing is sent, so the
    # stack keeps its record (UsePreviousValue).
    deployer = _FakeDeployer(
        connector_states={SRC: ["CREATING", "RUNNING"], SINK: ["CREATING", "RUNNING"]}
    )
    captured = _start_with_mode(deployer, start_gtid_mode=None)
    assert "StartGtidMode" not in dict(deployer.updates[0])
    assert not any("StartGtidMode" in m for m in captured)


def test_g20_a_start_with_no_start_point_blanks_watermark_but_records_the_mode() -> None:
    # Residual (1): a Start with nothing to offer blanks every Watermark* key -- the record
    # must not live there.
    deployer = _FakeDeployer(
        connector_states={SRC: ["CREATING", "RUNNING"], SINK: ["CREATING", "RUNNING"]}
    )
    _start_with_mode(deployer, start_gtid_mode="OFF", watermark=None)
    only = dict(deployer.updates[0])
    for key in ("WatermarkBinlogFile", "WatermarkBinlogPos", "WatermarkGtids",
                "WatermarkTsSec"):
        assert only[key] == "", key
    assert only["StartGtidMode"] == "OFF"


def test_g20_the_record_is_sent_only_with_a_template_that_declares_it() -> None:
    # UsePreviousTemplate (no bundled template) on a stack deployed before G20: its template
    # has no StartGtidMode, so sending one would fail the update -- skipped, judged as before.
    older = _FakeDeployer(
        connector_states={SRC: ["CREATING", "RUNNING"], SINK: ["CREATING", "RUNNING"]}
    )
    _start_with_mode(older, start_gtid_mode="ON", template_body=None)
    assert "StartGtidMode" not in dict(older.updates[0])
    # The same with a stack that already declares it: recorded.
    newer = _FakeDeployer(
        connector_states={SRC: ["CREATING", "RUNNING"], SINK: ["CREATING", "RUNNING"]},
        discovery_params={"StartGtidMode": "OFF"},
    )
    _start_with_mode(newer, start_gtid_mode="ON", template_body=None)
    assert dict(newer.updates[0])["StartGtidMode"] == "ON"


def test_g20_the_record_never_bounces_running_connectors() -> None:
    # Both RUNNING with the requested configuration: nothing is submitted, even with a mode
    # to record -- and a stack whose recorded mode differs is not "changed".
    params = dict(_connector_overrides(), StartGtidMode="OFF")
    deployer = _FakeDeployer(
        connector_states={SRC: ["RUNNING"], SINK: ["RUNNING"]}, discovery_params=params,
    )
    captured = _start_with_mode(deployer, start_gtid_mode="ON")
    assert deployer.updates == []
    assert any("already RUNNING with the requested configuration" in m for m in captured)
    assert not any("StartGtidMode" in m for m in captured)


def test_start_bootstrap_fetch_failure_raises() -> None:
    handle = _FakeHandle()
    deployer = _FakeDeployer(bootstrap_error=CdcDeployError("not active"))
    with pytest.raises(CdcDeployError):
        _run_start(handle, deployer)
    assert _statuses(handle)["fetch_bootstrap"] == "IN_PROGRESS"
    assert deployer.updates == []  # never got to an update


def test_start_missing_cluster_arn_raises() -> None:
    handle = _FakeHandle()
    deployer = _FakeDeployer(cluster_arn=None)
    with pytest.raises(CdcDeployError):
        _run_start(handle, deployer)
    assert _statuses(handle)["fetch_bootstrap"] == "IN_PROGRESS"


def test_start_discover_failure_fails_first_stage_only() -> None:
    handle = _FakeHandle()
    deployer = _FakeDeployer(discover_error=CdcDeployError("missing"))
    with pytest.raises(CdcDeployError):
        _run_start(handle, deployer)
    statuses = _statuses(handle)
    assert statuses["discover_stack"] == "IN_PROGRESS"
    assert statuses["pipeline_running"] == "PENDING"


# ---------------------------------------------------------------------------
# run_cdc_stop
# ---------------------------------------------------------------------------


def test_stop_happy_path() -> None:
    handle = _FakeHandle()
    _, on_log = _logs()
    deployer = _FakeDeployer(discovery_params={"MskBootstrapServers": "b-1:9098"})
    run_cdc_stop(
        handle, stack_name=STACK, deployer=deployer, on_log=on_log,
        sleep=lambda _s: None, stop_timeout_seconds=5.0, poll_interval_seconds=0.0,
    )
    assert all(s == "DONE" for s in _statuses(handle).values())
    # Stop blanks the bootstrap.
    assert dict(deployer.updates[0]) == {"MskBootstrapServers": ""}


def test_stop_already_stopped_submits_nothing() -> None:
    handle = _FakeHandle()
    logs, on_log = _logs()
    deployer = _FakeDeployer(discovery_params={"MskBootstrapServers": ""})
    run_cdc_stop(
        handle, stack_name=STACK, deployer=deployer, on_log=on_log,
        sleep=lambda _s: None,
    )
    assert all(s == "DONE" for s in _statuses(handle).values())
    assert deployer.updates == []
    assert any("already stopped" in m for m in logs)


# ---------------------------------------------------------------------------
# run_cdc_delete
# ---------------------------------------------------------------------------


def test_delete_happy_path() -> None:
    handle = _FakeHandle()
    _, on_log = _logs()
    existing = CdcStackDiscovery("CREATE_COMPLETE", {}, True)
    deployer = _FakeDeployer(existing=existing, stack_statuses=("DELETE_IN_PROGRESS", None))
    # No region -> the secret-cleanup stage is skipped (still DONE), no AWS call.
    run_cdc_delete(
        handle, stack_name=STACK, deployer=deployer, on_log=on_log,
        sleep=lambda _s: None, delete_timeout_seconds=5.0, poll_interval_seconds=0.0,
    )
    assert all(s == "DONE" for s in _statuses(handle).values())
    assert "delete_stack" in deployer.calls


@pytest.mark.parametrize("new_host, retry", [
    ("pg.example", False), ("other.example", False), ("pg.example", True)])
def test_delete_leaves_what_a_new_stack_of_the_same_name_uses(
    monkeypatch, new_host, retry
) -> None:
    """Another session deployed the name again between two polls of this delete. The job took
    the new stack for its own, dropped its slot, and could use its secret."""
    from dsql_migrator.core import cdc_deployer, secrets

    touched: list = []
    monkeypatch.setattr(
        cdc_deployer, "_drop_pg_source_replication", lambda *_a, **_k: touched.append("slot"))
    monkeypatch.setattr(secrets, "delete_source_secret", lambda **_k: touched.append("secret"))
    params = {"EngineType": "postgres", "SourceDbHostname": "pg.example"}
    deployer = _FakeDeployer(
        existing=CdcStackDiscovery("CREATE_COMPLETE", params, True),
        stack_statuses=(
            ("DELETE_FAILED", "DELETE_FAILED", "CREATE_IN_PROGRESS") if retry
            else ("DELETE_IN_PROGRESS", "CREATE_IN_PROGRESS", "CREATE_COMPLETE")),
    )
    delete = deployer.delete_stack

    def _delete_stack(name, **_kwargs):
        delete(name)
        deployer._existing = CdcStackDiscovery(
            "CREATE_IN_PROGRESS", {**params, "SourceDbHostname": new_host}, False)

    deployer.delete_stack = _delete_stack
    if retry:
        monkeypatch.setattr(
            cdc_deployer, "_retry_failed_delete",
            lambda dep, name, **k: cdc_deployer._wait_stack_settles(
                dep, name, driver=k["driver"], since=cdc_deployer._now(), timeout=5.0,
                interval=0.0, vanish_ok=True))
    handle, (logs, on_log), steps, residue = _FakeHandle(), _logs(), [], []
    run_cdc_delete(
        handle, stack_name=STACK, deployer=deployer, on_log=on_log, region="us-east-1",
        sleep=lambda _s: None, delete_timeout_seconds=5.0, poll_interval_seconds=0.0,
        on_step=lambda *step: steps.append(step), on_residue=residue.append,
    )
    assert touched == [] and set(_statuses(handle).values()) == {"DONE"}
    assert steps[-1] == ("in_use", {"EngineType": "postgres", "SourceDbHostname": new_host})
    assert "created the stack" in residue[-1] and residue[-1] in logs[-1]


class _SlotRes:
    def __init__(self, rows):
        self._rows = list(rows)

    def first(self):  # noqa: ANN201
        return self._rows[0] if self._rows else None


class _SlotConn:
    """Fake source connection: slot+publication exist, records the drop statements."""

    def __init__(self):
        self.sql: list[str] = []
        self.params: list[dict] = []

    def __enter__(self):  # noqa: ANN204
        return self

    def __exit__(self, *_a):  # noqa: ANN204
        return False

    def execute(self, statement, params=None):  # noqa: ANN001, ANN201
        s = str(statement)
        self.sql.append(s)
        self.params.append(params or {})
        up = " ".join(s.upper().split())
        if "FROM PG_REPLICATION_SLOTS" in up or "FROM PG_PUBLICATION" in up:
            return _SlotRes([(1,)])  # both exist -> drops are issued
        return _SlotRes([])


def _patch_pg_teardown(monkeypatch, *, engine):
    """Patch the PG source-write engine + secret resolution/deletion for a delete test."""
    from dsql_migrator.config import SecretValue
    from dsql_migrator.core import cdc_pg_slot
    import dsql_migrator.core.secrets as secrets

    monkeypatch.setattr(
        cdc_pg_slot, "build_pg_source_write_engine", lambda src, pw: engine
    )
    monkeypatch.setattr(
        secrets, "resolve_source_secret",
        lambda sid, prof, region=None: ("cdc_user", SecretValue("pw")),
    )
    monkeypatch.setattr(
        secrets, "delete_source_secret",
        lambda **k: "scheduled",  # avoid a real Secrets Manager call in cleanup_secret
    )


_PG_DELETE_PARAMS = {
    "EngineType": "postgres",
    "SourceDbHostname": "pg.abc.us-east-1.rds.amazonaws.com",
    "SourceDbPort": "5432",
    "PgDatabaseName": "app",
}


def test_delete_drops_pg_replication_slot_before_secret_cleanup(monkeypatch) -> None:
    # A PostgreSQL cdc-stack teardown must drop the logical replication slot +
    # publication on the source (after the stack/connectors are gone, before the
    # secret is deleted). A slot left behind pins source WAL.
    conn = _SlotConn()

    class _Eng:
        def connect(self):  # noqa: ANN201
            return conn

        def dispose(self) -> None:
            self.disposed = True

    engine = _Eng()
    _patch_pg_teardown(monkeypatch, engine=engine)
    serve(monkeypatch, instances=[(_PG_DELETE_PARAMS["SourceDbHostname"], "postgres")])

    handle = _FakeHandle()
    logs, on_log = _logs()
    existing = CdcStackDiscovery("CREATE_COMPLETE", dict(_PG_DELETE_PARAMS), True)
    deployer = _FakeDeployer(existing=existing, stack_statuses=("DELETE_IN_PROGRESS", None))
    run_cdc_delete(
        handle, stack_name=STACK, deployer=deployer, on_log=on_log,
        region="us-east-1", sleep=lambda _s: None,
        delete_timeout_seconds=5.0, poll_interval_seconds=0.0,
    )
    assert all(s == "DONE" for s in _statuses(handle).values())
    writes = " ".join(conn.sql).upper()
    assert "PG_DROP_REPLICATION_SLOT" in writes
    assert "DROP PUBLICATION IF EXISTS" in writes
    assert engine.disposed is True  # source write engine disposed (no leak)


def test_delete_uses_deployed_slot_name_and_secret_fallback(monkeypatch) -> None:
    # Teardown must drop the DEPLOYED slot name (PgSlotName from the stack params, which
    # is the exact name the connector used even if the session's stack name drifted), and
    # -- for a Secrets-Manager-auth source with no tool-managed secret -- fall back to the
    # stack's own SourceSecretArn.
    from dsql_migrator.config import SecretValue
    from dsql_migrator.core import cdc_pg_slot
    import dsql_migrator.core.secrets as secrets
    from dsql_migrator.core.secrets import SecretResolutionError

    conn = _SlotConn()

    class _Eng:
        def connect(self):  # noqa: ANN201
            return conn

        def dispose(self) -> None:
            self.disposed = True

    engine = _Eng()
    monkeypatch.setattr(cdc_pg_slot, "build_pg_source_write_engine", lambda src, pw: engine)
    monkeypatch.setattr(secrets, "delete_source_secret", lambda **k: "absent")
    serve(monkeypatch, instances=[(_PG_DELETE_PARAMS["SourceDbHostname"], "postgres")])
    resolved = []

    def _resolve(secret_id, prof, region=None):
        resolved.append(secret_id)
        if secret_id.startswith("mysql-dsql-migrator/cdc/"):
            raise SecretResolutionError("no tool secret")  # SM-auth source: none created
        return ("cdc_user", SecretValue("pw"))

    monkeypatch.setattr(secrets, "resolve_source_secret", _resolve)

    handle = _FakeHandle()
    _, on_log = _logs()
    params = dict(_PG_DELETE_PARAMS)
    params["PgSlotName"] = "dsqlmig_deployed_slot"
    params["PgPublicationName"] = "dsqlmig_pub_deployed"
    params["SourceSecretArn"] = "arn:aws:secretsmanager:us-east-1:1:secret:customer-abc"
    existing = CdcStackDiscovery("CREATE_COMPLETE", params, True)
    deployer = _FakeDeployer(existing=existing, stack_statuses=("DELETE_IN_PROGRESS", None))
    run_cdc_delete(
        handle, stack_name=STACK, deployer=deployer, on_log=on_log,
        region="us-east-1", sleep=lambda _s: None,
        delete_timeout_seconds=5.0, poll_interval_seconds=0.0,
    )
    # Dropped the DEPLOYED slot name (a bind param) and publication (inlined), not
    # re-derived ones.
    slot_params = [p.get("name") for p in conn.params if p.get("name")]
    assert "dsqlmig_deployed_slot" in slot_params
    assert "dsqlmig_pub_deployed" in " ".join(conn.sql)
    # Fell back to the stack's customer secret after the tool secret was absent.
    assert any(s.startswith("arn:aws:secretsmanager") for s in resolved), resolved


def test_delete_absent_stack_warns_about_a_possible_orphan_slot() -> None:
    # When the stack is gone (deleted out-of-band), the drop can't run; a loud reminder
    # must name the slot that may still pin WAL on the source.
    handle = _FakeHandle()
    logs, on_log = _logs()
    deployer = _FakeDeployer(existing="absent")
    run_cdc_delete(
        handle, stack_name=STACK, deployer=deployer, on_log=on_log, sleep=lambda _s: None,
    )
    assert any("pg_drop_replication_slot" in m for m in logs), logs


def test_delete_mysql_stack_never_touches_the_source(monkeypatch) -> None:
    # A MySQL teardown must be byte-identical: no source-write engine is ever built.
    from dsql_migrator.core import cdc_pg_slot

    built: list = []
    monkeypatch.setattr(
        cdc_pg_slot, "build_pg_source_write_engine",
        lambda src, pw: built.append((src, pw)),
    )
    handle = _FakeHandle()
    _, on_log = _logs()
    # No EngineType (or "mysql") -> the PG slot-drop branch never runs.
    existing = CdcStackDiscovery("CREATE_COMPLETE", {}, True)
    deployer = _FakeDeployer(existing=existing, stack_statuses=("DELETE_IN_PROGRESS", None))
    run_cdc_delete(
        handle, stack_name=STACK, deployer=deployer, on_log=on_log,
        sleep=lambda _s: None, delete_timeout_seconds=5.0, poll_interval_seconds=0.0,
    )
    assert all(s == "DONE" for s in _statuses(handle).values())
    assert built == []  # source never contacted for a MySQL teardown


def test_delete_pg_slot_drop_failure_is_loud_but_not_fatal(monkeypatch) -> None:
    # A surviving slot is a production-disk hazard, so a drop failure logs a prominent
    # manual-drop reminder -- but never fails the (already-complete) infra teardown.
    from dsql_migrator.core import cdc_pg_slot
    import dsql_migrator.core.secrets as secrets

    def _boom(src, pw):
        raise RuntimeError("cannot reach source")

    serve(monkeypatch, instances=[(_PG_DELETE_PARAMS["SourceDbHostname"], "postgres")])
    monkeypatch.setattr(cdc_pg_slot, "build_pg_source_write_engine", _boom)
    monkeypatch.setattr(
        secrets, "resolve_source_secret",
        lambda sid, prof, region=None: ("cdc_user", None),
    )
    monkeypatch.setattr(secrets, "delete_source_secret", lambda **k: "scheduled")

    handle = _FakeHandle()
    logs, on_log = _logs()
    existing = CdcStackDiscovery("CREATE_COMPLETE", dict(_PG_DELETE_PARAMS), True)
    deployer = _FakeDeployer(existing=existing, stack_statuses=("DELETE_IN_PROGRESS", None))
    run_cdc_delete(
        handle, stack_name=STACK, deployer=deployer, on_log=on_log,
        region="us-east-1", sleep=lambda _s: None,
        delete_timeout_seconds=5.0, poll_interval_seconds=0.0,
    )
    # Teardown still completes...
    assert all(s == "DONE" for s in _statuses(handle).values())
    # ...with a loud manual-drop reminder naming pg_drop_replication_slot.
    assert any(
        "WARNING" in m and "pg_drop_replication_slot" in m for m in logs
    ), logs
    assert any("cannot reach source" in m for m in logs), logs


def test_delete_pg_missing_host_skips_drop_gracefully(monkeypatch) -> None:
    # A PostgreSQL teardown whose captured stack params carry no source host cannot
    # reconstruct the source connection, so the slot drop is skipped BEFORE any engine
    # is built -- but it must log a loud manual-drop reminder (a surviving slot pins
    # WAL) and let the (already-complete) teardown finish.
    from dsql_migrator.core import cdc_pg_slot

    built: list = []
    monkeypatch.setattr(
        cdc_pg_slot, "build_pg_source_write_engine",
        lambda src, pw: built.append((src, pw)),
    )
    handle = _FakeHandle()
    logs, on_log = _logs()
    params = dict(_PG_DELETE_PARAMS)
    params["SourceDbHostname"] = ""
    existing = CdcStackDiscovery("CREATE_COMPLETE", params, True)
    deployer = _FakeDeployer(existing=existing, stack_statuses=("DELETE_IN_PROGRESS", None))
    run_cdc_delete(
        handle, stack_name=STACK, deployer=deployer, on_log=on_log,
        sleep=lambda _s: None, delete_timeout_seconds=5.0, poll_interval_seconds=0.0,
    )
    assert all(s == "DONE" for s in _statuses(handle).values())
    assert built == []  # no source engine built when the host is unknown
    assert any(
        "WARNING" in m and "source host" in m and "pg_drop_replication_slot" in m
        for m in logs
    ), logs


def test_delete_pg_no_credentials_skips_drop_gracefully(monkeypatch) -> None:
    # A PostgreSQL teardown where the source credentials can't be resolved (no
    # tool-managed secret and no stack SourceSecretArn/Name fallback) must catch the
    # SecretResolutionError, never build a source engine, log a loud manual-drop
    # reminder, and let the (already-complete) teardown finish.
    from dsql_migrator.core import cdc_pg_slot
    import dsql_migrator.core.secrets as secrets
    from dsql_migrator.core.secrets import SecretResolutionError

    built: list = []
    monkeypatch.setattr(
        cdc_pg_slot, "build_pg_source_write_engine",
        lambda src, pw: built.append((src, pw)),
    )
    monkeypatch.setattr(
        secrets, "resolve_source_secret",
        lambda secret_id, prof, region=None: (_ for _ in ()).throw(
            SecretResolutionError("none")
        ),
    )
    monkeypatch.setattr(secrets, "delete_source_secret", lambda **k: "absent")
    serve(monkeypatch, instances=[(_PG_DELETE_PARAMS["SourceDbHostname"], "postgres")])

    handle = _FakeHandle()
    logs, on_log = _logs()
    params = dict(_PG_DELETE_PARAMS)  # no SourceSecretArn/Name -> no fallback
    existing = CdcStackDiscovery("CREATE_COMPLETE", params, True)
    deployer = _FakeDeployer(existing=existing, stack_statuses=("DELETE_IN_PROGRESS", None))
    run_cdc_delete(
        handle, stack_name=STACK, deployer=deployer, on_log=on_log, region="us-east-1",
        sleep=lambda _s: None, delete_timeout_seconds=5.0, poll_interval_seconds=0.0,
    )
    assert all(s == "DONE" for s in _statuses(handle).values())
    assert built == []  # creds unresolved -> engine never built
    assert any(
        "WARNING" in m and "pg_drop_replication_slot" in m for m in logs
    ), logs


def test_delete_absent_stack_is_noop_success() -> None:
    handle = _FakeHandle()
    logs, on_log = _logs()
    deployer = _FakeDeployer(existing="absent")
    run_cdc_delete(
        handle, stack_name=STACK, deployer=deployer, on_log=on_log,
        sleep=lambda _s: None,
    )
    assert all(s == "DONE" for s in _statuses(handle).values())
    assert "delete_stack" not in deployer.calls
    assert any("does not exist" in m for m in logs)


def test_delete_inflight_stack_raises_wait_and_retry() -> None:
    # A stack mid-operation (a create/update/rollback still running) cannot be
    # deleted yet -- submitting a delete now races the live op. Stop with a clear
    # wait-and-retry message and do NOT call delete_stack.
    from dsql_migrator.core.cdc_deployer import CdcDeployError

    handle = _FakeHandle()
    _, on_log = _logs()
    existing = CdcStackDiscovery("UPDATE_ROLLBACK_IN_PROGRESS", {}, False)
    deployer = _FakeDeployer(existing=existing)
    with pytest.raises(CdcDeployError) as ei:
        run_cdc_delete(
            handle, stack_name=STACK, deployer=deployer, on_log=on_log,
            sleep=lambda _s: None,
        )
    assert "still" in str(ei.value) and "Wait" in str(ei.value)
    assert "delete_stack" not in deployer.calls  # no blind, doomed submit


def test_delete_when_already_deleting_skips_submit_and_waits() -> None:
    # If a deletion is ALREADY underway (DELETE_IN_PROGRESS), don't re-submit --
    # just wait for it to finish (it then vanishes -> success).
    handle = _FakeHandle()
    logs, on_log = _logs()
    existing = CdcStackDiscovery("DELETE_IN_PROGRESS", {}, False)
    deployer = _FakeDeployer(existing=existing, stack_statuses=("DELETE_IN_PROGRESS", None))
    run_cdc_delete(
        handle, stack_name=STACK, deployer=deployer, on_log=on_log,
        sleep=lambda _s: None, delete_timeout_seconds=5.0, poll_interval_seconds=0.0,
    )
    assert all(s == "DONE" for s in _statuses(handle).values())
    assert "delete_stack" not in deployer.calls  # already in flight -> no re-submit
    assert any("already in progress" in m for m in logs)


def test_delete_logs_seeder_eni_reclamation() -> None:
    """The delete wait must report seeder-ENI reclamation, which CFN is silent about.

    CloudFormation emits no event during the ~15-20 min AWS spends releasing the
    in-VPC seeder Lambda's ENIs before MskCluster can go, so the log looked frozen. The
    wait now polls the count and logs the wait, then the release.
    """
    handle = _FakeHandle()
    logs, on_log = _logs()
    existing = CdcStackDiscovery("CREATE_COMPLETE", {}, True)
    # Two ENIs pending for two polls, then released, then the stack vanishes.
    deployer = _FakeDeployer(
        existing=existing,
        stack_statuses=("DELETE_IN_PROGRESS", "DELETE_IN_PROGRESS", None),
        seeder_eni_counts=[2, 2, 0],
    )
    run_cdc_delete(
        handle, stack_name=STACK, deployer=deployer, on_log=on_log,
        sleep=lambda _s: None, delete_timeout_seconds=5.0, poll_interval_seconds=0.0,
    )
    joined = " ".join(logs)
    assert "reclaim 2 seeder network interfaces" in joined
    assert "Seeder network interfaces released." in joined


def test_delete_eni_wait_not_logged_on_every_poll() -> None:
    """Rapid polls within the re-report interval must not each emit a line.

    The wait reports on CHANGE plus at most every _ENI_REPORT_INTERVAL_SECONDS, so a
    burst of polls (as here, with no wall-clock advance) yields ONE line rather than one
    per poll -- otherwise the ENI reporting would drown the stack events.
    """
    handle = _FakeHandle()
    logs, on_log = _logs()
    existing = CdcStackDiscovery("CREATE_COMPLETE", {}, True)
    deployer = _FakeDeployer(
        existing=existing,
        stack_statuses=("DELETE_IN_PROGRESS",) * 4 + (None,),
        seeder_eni_counts=[1, 1, 1, 1, 0],
    )
    run_cdc_delete(
        handle, stack_name=STACK, deployer=deployer, on_log=on_log,
        sleep=lambda _s: None, delete_timeout_seconds=5.0, poll_interval_seconds=0.0,
    )
    waiting_lines = [m for m in logs if "reclaim 1 seeder network interface" in m]
    assert len(waiting_lines) == 1, f"expected one waiting line, got {waiting_lines}"


def test_delete_eni_wait_is_re_reported_while_it_drags_on() -> None:
    """The reported defect: an 18m30s silent gap before "released".

    Logging only on CHANGE meant that during the ~15-20 min reclamation -- which emits
    no CloudFormation events -- the log went completely silent, so the teardown read as
    hung and the user only learned what happened after it finished. The wait must
    re-report periodically, with elapsed minutes, while the count is unchanged.
    """
    import itertools
    import time

    import dsql_migrator.core.cdc_deployer as cdc_deployer

    handle = _FakeHandle()
    logs, on_log = _logs()
    existing = CdcStackDiscovery("CREATE_COMPLETE", {}, True)
    # ENIs stay pending for many polls, then clear.
    deployer = _FakeDeployer(
        existing=existing,
        stack_statuses=("DELETE_IN_PROGRESS",) * 20 + (None,),
        seeder_eni_counts=[2] * 20 + [0],
    )
    # Advance the monotonic clock 30s per read, mirroring the real 30s poll interval.
    clock = itertools.count(0.0, 30.0)
    original = time.monotonic
    time.monotonic = lambda: next(clock)
    try:
        run_cdc_delete(
            handle, stack_name=STACK, deployer=deployer, on_log=on_log,
            sleep=lambda _s: None,
            delete_timeout_seconds=1e9, poll_interval_seconds=0.0,
        )
    finally:
        time.monotonic = original

    waiting = [m for m in logs if "seeder network interface" in m]
    assert len(waiting) > 1, (
        f"the wait must be re-reported while it drags on, got {len(waiting)}: {waiting}"
    )
    # And the re-reports must carry elapsed time, so it reads as progressing.
    assert any("min so far" in m for m in waiting), (
        f"re-reports must include elapsed minutes; got {waiting}"
    )
    # The first line stays clean (no "0 min so far").
    assert "min so far" not in waiting[0]


def test_delete_no_release_line_when_enis_were_never_pending() -> None:
    """"Released" must only fire after we actually saw some pending.

    If the count is 0 from the first poll (a stack with no seeder, or already
    reclaimed), announcing "released" would be a message about something that never
    happened. The line is gated on having previously seen a positive count.
    """
    handle = _FakeHandle()
    logs, on_log = _logs()
    existing = CdcStackDiscovery("CREATE_COMPLETE", {}, True)
    deployer = _FakeDeployer(
        existing=existing,
        stack_statuses=("DELETE_IN_PROGRESS", None),
        seeder_eni_counts=[0, 0],  # never any pending
    )
    run_cdc_delete(
        handle, stack_name=STACK, deployer=deployer, on_log=on_log,
        sleep=lambda _s: None, delete_timeout_seconds=5.0, poll_interval_seconds=0.0,
    )
    assert not any("released" in m.lower() for m in logs), (
        "must not claim ENIs were released when none were ever pending"
    )


def test_delete_without_eni_data_logs_no_eni_line() -> None:
    # seeder_eni_count returning None (SG unresolved / read error) must not emit a
    # line at all -- absence of data is not "released".
    handle = _FakeHandle()
    logs, on_log = _logs()
    existing = CdcStackDiscovery("CREATE_COMPLETE", {}, True)
    deployer = _FakeDeployer(
        existing=existing,
        stack_statuses=("DELETE_IN_PROGRESS", None),
        seeder_eni_counts=None,  # -> seeder_eni_count returns None
    )
    run_cdc_delete(
        handle, stack_name=STACK, deployer=deployer, on_log=on_log,
        sleep=lambda _s: None, delete_timeout_seconds=5.0, poll_interval_seconds=0.0,
    )
    assert not any("seeder network interface" in m for m in logs)


def test_cdccore_8_the_eni_reporter_is_its_own_unit() -> None:
    # cdccore-8: the reporting is _SeederEniReporter, driven one poll at a time, so the
    # whole rule can be exercised without a stack wait: first reading logs, an unchanged
    # count within the interval does not, an unreadable count is not a reading, and
    # "released" follows a count that had been pending.
    import time
    from types import SimpleNamespace

    import dsql_migrator.core.cdc_deployer as cdc_deployer

    counts: list = [2, 2, None, 0]
    deployer = SimpleNamespace(seeder_eni_count=lambda _name: counts.pop(0))
    logs: list[str] = []
    driver = SimpleNamespace(log=logs.append)
    reporter = cdc_deployer._SeederEniReporter()
    original, clock = time.monotonic, iter([0.0, 1.0, 2.0, 3.0])
    time.monotonic = lambda: next(clock)
    try:
        for _ in range(4):
            reporter.report(deployer, STACK, driver)
    finally:
        time.monotonic = original
    assert len(logs) == 2, logs
    assert "reclaim 2 seeder network interfaces" in logs[0]
    assert "min so far" not in logs[0]
    assert logs[1] == "Seeder network interfaces released."


def test_delete_cleans_up_source_secret_when_region_given(monkeypatch) -> None:
    handle = _FakeHandle()
    logs, on_log = _logs()
    existing = CdcStackDiscovery("CREATE_COMPLETE", {}, True)
    deployer = _FakeDeployer(existing=existing, stack_statuses=("DELETE_IN_PROGRESS", None))

    seen: dict = {}

    def _fake_delete(*, stack_name, aws_profile, region, not_modified_since=None):
        seen.update(
            stack_name=stack_name, aws_profile=aws_profile, region=region,
            not_modified_since=not_modified_since,
        )
        return "deleted"

    monkeypatch.setattr(
        "dsql_migrator.core.secrets.delete_source_secret", _fake_delete
    )

    run_cdc_delete(
        handle, stack_name=STACK, deployer=deployer, on_log=on_log,
        region="us-east-1", aws_profile="prof",
        sleep=lambda _s: None, delete_timeout_seconds=5.0, poll_interval_seconds=0.0,
    )
    assert all(s == "DONE" for s in _statuses(handle).values())
    assert seen["stack_name"] == STACK
    assert seen["aws_profile"] == "prof"
    assert seen["region"] == "us-east-1"
    # The teardown's start time must reach the cleanup: it is what stops this teardown
    # deleting a secret a NEWER deployment upserted while it was still polling (the UI
    # re-probes every 5 s, the teardown every 30 s, so that window is real).
    assert seen["not_modified_since"] is not None
    assert seen["not_modified_since"].tzinfo is not None, "must be tz-aware for comparison"
    assert any("scheduled for deletion" in m for m in logs)


def test_delete_secret_cleanup_failure_is_not_fatal(monkeypatch) -> None:
    from dsql_migrator.core.secrets import SecretProvisionError

    handle = _FakeHandle()
    logs, on_log = _logs()
    existing = CdcStackDiscovery("CREATE_COMPLETE", {}, True)
    deployer = _FakeDeployer(existing=existing, stack_statuses=("DELETE_IN_PROGRESS", None))

    def _fail(**_kw):
        raise SecretProvisionError("Could not delete the source secret 's': denied")

    monkeypatch.setattr(
        "dsql_migrator.core.secrets.delete_source_secret", _fail
    )

    # The stack is already gone; a secret-cleanup failure must NOT fail teardown.
    run_cdc_delete(
        handle, stack_name=STACK, deployer=deployer, on_log=on_log,
        region="us-east-1",
        sleep=lambda _s: None, delete_timeout_seconds=5.0, poll_interval_seconds=0.0,
    )
    assert all(s == "DONE" for s in _statuses(handle).values())
    assert any("WARNING" in m and "manually" in m for m in logs)


def test_delete_skips_secret_cleanup_when_disabled(monkeypatch) -> None:
    handle = _FakeHandle()
    logs, on_log = _logs()
    existing = CdcStackDiscovery("CREATE_COMPLETE", {}, True)
    deployer = _FakeDeployer(existing=existing, stack_statuses=("DELETE_IN_PROGRESS", None))

    def _boom(**_kw):  # pragma: no cover - must not be called
        raise AssertionError("delete_source_secret must not run when disabled")

    monkeypatch.setattr(
        "dsql_migrator.core.secrets.delete_source_secret", _boom
    )

    # SM-auth source -> cleanup_source_secret=False; the customer's secret is safe.
    run_cdc_delete(
        handle, stack_name=STACK, deployer=deployer, on_log=on_log,
        region="us-east-1", cleanup_source_secret=False,
        sleep=lambda _s: None, delete_timeout_seconds=5.0, poll_interval_seconds=0.0,
    )
    assert all(s == "DONE" for s in _statuses(handle).values())
    assert any("Skipped source-secret cleanup" in m for m in logs)


# ---------------------------------------------------------------------------
# cancellation
# ---------------------------------------------------------------------------


def test_start_cancel_stops_early() -> None:
    handle = _FakeHandle(cancelled=True)
    deployer = _FakeDeployer()
    _run_start(handle, deployer)
    # Cancelled before submitting the source pass.
    assert _statuses(handle)["pipeline_running"] == "PENDING"


def test_stage_lists_have_unique_ids() -> None:
    for stages in (CDC_INFRA_STAGES, CDC_START_STAGES, CDC_STOP_STAGES, CDC_DELETE_STAGES):
        ids = [s[0] for s in stages]
        assert len(ids) == len(set(ids))


# ---------------------------------------------------------------------------
# MSK partition-quota detection + actionable failure
# ---------------------------------------------------------------------------


def test_partition_quota_message_detector() -> None:
    from dsql_migrator.core.cdc_deployer import _is_partition_quota_message

    assert _is_partition_quota_message(
        "Quota exceeded for maximum number of partitions"
    )
    assert _is_partition_quota_message("partition limit reached")
    assert not _is_partition_quota_message("Resource creation cancelled")
    assert not _is_partition_quota_message("")


def test_infra_failure_with_partition_quota_event_is_actionable() -> None:
    # A create that fails AFTER a partition-quota event surfaces the recovery
    # instruction (delete the whole stack + redeploy), not the opaque generic text.
    handle = _FakeHandle()
    logs, on_log = _logs()
    deployer = _FakeDeployer(
        stack_statuses=("CREATE_IN_PROGRESS", "ROLLBACK_COMPLETE"),
        events=[("MskCluster", "CREATE_FAILED",
                 "Quota exceeded for maximum number of partitions")],
    )
    with pytest.raises(CdcDeployError) as excinfo:
        run_cdc_infra_deploy(
            handle, stack_name=STACK, template_body="t", params=_infra_params(),
            deployer=deployer, on_log=on_log, region="us-east-1",
            s3_client=_FakeS3(), sts_client=_FakeSts(),
            sleep=lambda _s: None, create_timeout_seconds=5.0,
            poll_interval_seconds=0.0,
        )
    msg = str(excinfo.value)
    assert "partition quota" in msg.lower()
    assert "Delete CDC infrastructure" in msg


# ---------------------------------------------------------------------------
# Worker-log failure diagnosis (the real cause is in the connector log, not the
# generic CloudFormation event)
# ---------------------------------------------------------------------------


def test_diagnose_connector_log_classifies_known_signatures() -> None:
    from dsql_migrator.core.cdc_deployer import _diagnose_connector_log

    quota = _diagnose_connector_log(
        SRC, "...Quota exceeded for maximum number of partitions..."
    )
    assert quota is not None and "Delete CDC infrastructure" in quota

    conn = _diagnose_connector_log(SRC, "com.mysql.cj... Communications link failure")
    assert conn is not None and "could not reach the source MySQL" in conn

    sdk = _diagnose_connector_log(SRC, "java.lang.NoSuchFieldError: AUTH_SCHEME_PROVIDER")
    assert sdk is not None and "plugin-packaging defect" in sdk

    denied = _diagnose_connector_log(SRC, "Access denied for user 'cdc'@'10.0.0.1'")
    assert denied is not None and "access denied" in denied.lower()

    # Nothing recognizable -> None (caller falls back to the raw state).
    assert _diagnose_connector_log(SRC, "some unrelated info line") is None
    assert _diagnose_connector_log(SRC, "") is None


def test_connector_failed_surfaces_worker_log_guidance() -> None:
    # A connector that flips to FAILED with a partition-quota worker log surfaces
    # the actionable recovery instruction, not the opaque "entered FAILED state".
    handle = _FakeHandle()
    deployer = _FakeDeployer(
        connector_states={SRC: ["CREATING", "FAILED"]},
        connector_logs={SRC: "ERROR ... Quota exceeded for maximum number of partitions"},
    )
    with pytest.raises(CdcDeployError) as excinfo:
        _run_start(handle, deployer)
    msg = str(excinfo.value)
    assert "partition quota" in msg.lower()
    assert "Delete CDC infrastructure" in msg


def test_connector_failed_without_known_log_falls_back_to_generic() -> None:
    # No recognizable worker-log signature -> the generic FAILED message (still
    # names the connector), never a crash -- and now the log's error line with it, because
    # the tail was already fetched and used to be thrown away.
    handle = _FakeHandle()
    deployer = _FakeDeployer(
        connector_states={SRC: ["CREATING", "FAILED"]},
        connector_logs={SRC: "just some unremarkable log output"},
    )
    with pytest.raises(CdcDeployError) as excinfo:
        _run_start(handle, deployer)
    msg = str(excinfo.value)
    assert "FAILED" in msg
    assert "just some unremarkable log output" in msg


def test_unmatched_worker_log_is_repeated_instead_of_discarded() -> None:
    """A failure nobody wrote a needle for must still say what the log said.

    This was the worst outcome in the CDC flow: the tail WAS fetched, no needle matched,
    and `_connector_failure_message` returned the bare "<connector> entered FAILED state."
    -- so an operator who had just waited out a billable connector create had to go read
    CloudWatch to learn anything at all. Repeating the error line is strictly more general
    than adding needles.
    """
    from dsql_migrator.core.cdc_deployer import (
        _connector_failure_message,
        _connector_log_excerpt,
        _connector_timeout_message,
    )

    class _Tail:
        def __init__(self, tail: str) -> None:
            self.tail = tail

        def connector_log_tail(self, _stack: str, _connector: str) -> str:
            return self.tail

    unknown = (
        "INFO  framework frame that is not the cause\n"
        "org.apache.kafka.connect.errors.ConnectException: nobody wrote a needle for this\n"
    )
    failed = _connector_failure_message(_Tail(unknown), "stack", SRC)
    assert "nobody wrote a needle for this" in failed
    assert failed.startswith(f"{SRC} entered FAILED state.")
    # The error line, not the INFO line above it.
    assert "framework frame" not in failed

    # The excerpt matters MOST on the timeout path (a task that dies at startup leaves the
    # connector in CREATING, so the state itself says nothing) -- it must survive, without
    # the "entered FAILED state" framing, which did not happen.
    timed = _connector_timeout_message(_Tail(unknown), "stack", SRC)
    assert "did not reach RUNNING in time" in timed
    assert "nobody wrote a needle for this" in timed
    assert "entered FAILED state" not in timed

    # Nothing to repeat -> exactly the old wording, on both paths.
    assert _connector_failure_message(_Tail(""), "stack", SRC) == (
        f"{SRC} entered FAILED state."
    )
    assert _connector_timeout_message(_Tail(""), "stack", SRC) == (
        f"{SRC} did not reach RUNNING in time."
    )

    # Property 7: this excerpt reaches the UI and the downloadable activity log, so a
    # credential-shaped token must never ride along, whatever a connector chose to log.
    assert _connector_log_excerpt("database.password=hunter2 was rejected") == (
        "database.password=*** was rejected"
    )
    assert "hunter2" not in _connector_failure_message(
        _Tail("Secret: aws_secret_access_key=AKIAEXAMPLEhunter2\n"), "stack", SRC
    )
    # Unbounded stack traces cannot flood the notice.
    assert len(_connector_log_excerpt("x" * 5000)) < 500


def test_connection_test_needle_is_a_last_resort_not_a_network_claim() -> None:
    """The needle must not out-rank the specific ones, and must not assert connectivity.

    `Failed testing connection for {} with user '{}'` reads like "could not reach the
    host", but in the shipped plugins it is NOT that: on PostgreSQL it is logged by the
    catch around `checkWalLevel` in PostgresConnectorTask (the same class that carries
    "wal_level property must be 'logical'"), and on MySQL by BinlogConnector's catch of ANY
    SQLException around connect() + SELECT version(). So wording it as a security-group
    problem would send the most common PostgreSQL CDC mistake -- wal_level=replica -- to
    the VPC, and ordering it above the replication-slot needle would take that guidance
    away from the tail that already gets it right.
    """
    from dsql_migrator.core.cdc_deployer import _diagnose_connector_log

    wal_level = (
        "Searching for existing replication slot\n"
        "Failed testing connection for jdbc:postgresql://db:5432/app with user 'cdc'\n"
        "org.postgresql.util.PSQLException: Postgres server wal_level property must be "
        "'logical' but is: 'replica'\n"
    )
    # Both substrings present -> the SPECIFIC needle wins and keeps its correct advice.
    guidance = _diagnose_connector_log(SRC, wal_level)
    assert guidance is not None
    assert "replication slot" in guidance
    assert "wal_level" in guidance
    # ...and nothing anywhere claims the worker could not connect.
    assert "could not connect" not in guidance.lower()
    assert "security group" not in guidance.lower()

    # A tail with only the connection-test line reaches the last-resort entry, which leads
    # with configuration and only then mentions the path.
    only_test = (
        "Failed testing connection for jdbc:postgresql://db:5432/app with user 'cdc'\n"
        "Caused by: java.net.SocketTimeoutException: connect timed out\n"
    )
    last_resort = _diagnose_connector_log(SRC, only_test)
    assert last_resort is not None
    assert "connection TEST" in last_resort
    assert "wal_level" in last_resort  # the most likely PG cause, named first
    assert "INBOUND" in last_resort  # the path, named as the fallback check
    # MySQL's own blocked-path needle still outranks it.
    both = "Communications link failure\nFailed testing connection for jdbc:mysql://h/db\n"
    assert "could not reach the source MySQL" in (_diagnose_connector_log(SRC, both) or "")


# ---------------------------------------------------------------------------
# _wait_connector_running: a connector-state READ failure must be surfaced, not
# masqueraded as "still creating" (the bug where a RUNNING source connector never
# advanced to the sink pass because connector_state kept returning None).
# ---------------------------------------------------------------------------


class _WaitDriver:
    """Minimal _StageDriver double for _wait_connector_running (no real sleeps)."""

    cancelled = False

    def __init__(self) -> None:
        self.logs: list[str] = []

    def heartbeat(self) -> None:
        pass

    def log(self, msg: str) -> None:
        self.logs.append(msg)

    def sleep(self, _seconds: float) -> None:
        pass  # never wait for real in tests


class _StateSeqDeployer:
    """Scripts connector_state as a sequence; an Exception item is RAISED (read error)."""

    def __init__(self, seq: list) -> None:
        self._seq = list(seq)

    def connector_state(self, _name: str):
        value = self._seq.pop(0) if len(self._seq) > 1 else self._seq[0]
        if isinstance(value, Exception):
            raise value
        return value

    def connector_log_tail(self, *_a, **_k) -> str:
        return ""


def _wait(deployer, *, timeout=1e9):
    _wait_connector_running(deployer, "c", "stage", _WaitDriver(), timeout, 0)


def test_wait_connector_running_returns_on_running() -> None:
    _wait(_StateSeqDeployer(["CREATING", "RUNNING"]))  # no raise = success


def test_wait_connector_running_tolerates_a_transient_read_blip() -> None:
    # One read error then RUNNING: a transient blip is tolerated (streak resets).
    _wait(_StateSeqDeployer([RuntimeError("throttled"), "RUNNING"]))


def test_wait_connector_running_surfaces_persistent_read_failure() -> None:
    # Every read fails (non-terminal): after the tolerance budget, fail WITH the
    # cause instead of looping on "creating…" forever.
    seq = [RuntimeError("kafkaconnect unreachable")] * (_MAX_STATE_READ_FAILURES + 1)
    with pytest.raises(CdcDeployError) as ei:
        _wait(_StateSeqDeployer(seq))
    assert "Could not read" in str(ei.value)


def test_wait_connector_running_fails_fast_on_expired_credentials() -> None:
    # A credential-expiry read error will not self-heal -> fail immediately (not
    # after burning the whole retry budget) with an actionable, retryable message.
    err = RuntimeError("ExpiredTokenException: the security token is expired")
    with pytest.raises(CdcDeployError) as ei:
        _wait(_StateSeqDeployer([err]))
    msg = str(ei.value)
    assert "Could not read" in msg and ("expired" in msg.lower() or "Credentials" in msg)


# --- External seed: does the DEPLOYED stack actually admit this host? ----------
# HostSubnetCidr (the cdc-stack's 9098 ingress source) is fixed when the stack is
# CREATED and rides UsePreviousValue into the Start pass, so it cannot be added now.
# Judging the deployed stack -- not local config -- is what covers an ADOPTED stack and
# a stack created from a different host, where local config says nothing.


def _run_start_external_with_admitted(admitted, own_ip, monkeypatch, seed_calls):
    import dsql_migrator.core.ec2_metadata as _em

    monkeypatch.setattr(_em, "local_ipv4", lambda: own_ip)
    handle = _FakeHandle()
    deployer = _FakeDeployer(
        connector_states={SRC: ["CREATING", "RUNNING"], SINK: ["CREATING", "RUNNING"]},
        discovery_params={"HostSubnetCidr": admitted} if admitted is not None else None,
    )
    _run_start_external(handle, deployer, seed_calls)
    return deployer


def test_external_seed_refuses_only_when_the_stack_admits_a_different_network(
    monkeypatch,
) -> None:
    import dsql_migrator.core.ec2_metadata as _em

    # REFUSE: a non-empty admitted CIDR that does not contain this host. Raised before
    # any Kafka I/O and before any submit_update, so nothing was created or changed --
    # and the message names the remedy instead of a 60s KafkaTimeoutError.
    monkeypatch.setattr(_em, "local_ipv4", lambda: "10.9.9.9")
    handle = _FakeHandle()
    deployer = _FakeDeployer(
        connector_states={SRC: ["CREATING", "RUNNING"], SINK: ["CREATING", "RUNNING"]},
        discovery_params={"HostSubnetCidr": "10.0.0.0/16"},
    )
    seed_calls: list[dict] = []
    with pytest.raises(CdcDeployError) as exc:
        _run_start_external(handle, deployer, seed_calls)
    msg = str(exc.value)
    assert "10.0.0.0/16" in msg and "10.9.9.9" in msg
    assert "No connectors were created" in msg
    assert seed_calls == []  # refused BEFORE any Kafka I/O
    assert deployer.updates == []


def test_external_seed_refuses_a_default_vpc_host_the_stack_does_not_admit(monkeypatch) -> None:
    """The removed bastion rule no longer counts as an admission path: a host in
    172.31.0.0/20 that the stack's HostSubnetCidr does not contain is refused up front."""
    seed_calls: list[dict] = []
    with pytest.raises(CdcDeployError) as exc:
        # A stack deployed after the rule's removal: it has no legacy bastion resource.
        _run_start_external_with_resources("10.0.0.0/16", "172.31.5.9", monkeypatch, seed_calls,
                                           resources=lambda lid: False)
    msg = str(exc.value)
    assert "10.0.0.0/16" in msg and "172.31.5.9" in msg
    assert seed_calls == []


@pytest.mark.parametrize(
    "admitted,own_ip",
    [
        # Admitted: this host is inside the registered network.
        ("10.0.0.0/16", "10.0.11.31"),
        # Empty admitted value: fails OPEN. This keeps the documented manual-ingress
        # maintainer flow and the laptop-deploy / in-VPC-start harness flow working.
        ("", "10.9.9.9"),
        (None, "10.9.9.9"),
        # Unknown local address (a sandbox with no route): fails OPEN, never guesses.
        ("10.0.0.0/16", None),
    ],
)
def test_external_seed_proceeds_whenever_refusal_is_not_certain(
    admitted, own_ip, monkeypatch
) -> None:
    seed_calls: list[dict] = []
    deployer = _run_start_external_with_admitted(
        admitted, own_ip, monkeypatch, seed_calls
    )
    assert len(seed_calls) == 1
    assert len(deployer.updates) == 1


# --- The DSQL_MIGRATOR_CDC_HOST_SUBNET_CIDR escape hatch, end to end -----------
# v0.1.503 shipped this chain broken while EVERY link passed in isolation: the dialog
# was fine, the param plumbing was fine, the capability gate was fine -- and Start CDC
# refused, because the backstop compared the admitted CIDR against a link-local address
# that local_ipv4() wrongly reported as the app's own. So this runs the whole chain, and
# deliberately does NOT monkeypatch local_ipv4: it patches the module's `socket` global
# so the REAL function executes. Patching local_ipv4 is what let the bug through.


def _link_local_socket(monkeypatch, bound="169.254.172.2"):
    from types import SimpleNamespace

    from dsql_migrator.core import ec2_metadata as _em

    class _S:
        def settimeout(self, _t):
            return None

        def connect(self, _a):
            return None

        def getsockname(self):
            return (bound, 0)

        def close(self):
            return None

    monkeypatch.delenv("ECS_CONTAINER_METADATA_URI_V4", raising=False)
    monkeypatch.setattr(
        _em,
        "socket",
        SimpleNamespace(AF_INET=2, SOCK_DGRAM=2, socket=lambda *_a, **_k: _S()),
    )


def test_the_configured_host_cidr_escape_hatch_works_end_to_end(monkeypatch) -> None:
    from dsql_migrator.core.cdc import msk_seed_admission

    cidr = "10.0.11.0/24"

    # Link 1: an explicitly configured CIDR is accepted and is NOT blocked.
    adm = msk_seed_admission(
        seed_mode="external",
        cdc_seed_mode="lambda",
        cdc_msk_access=True,
        configured_host_cidr=cidr,
        vpc_id="vpc-app",
        lookup=None,
    )
    assert adm.cidr == cidr and adm.blocker == ""

    # Link 2: it reaches the cdc-stack parameter that arms the 9098 ingress.
    from tests.test_cdc_stack_params import _infra  # noqa: PLC0415

    assert dict(_infra(seed_mode="external", host_subnet_cidr=cidr).filled)[
        "HostSubnetCidr"
    ] == cidr

    # Link 3: Start CDC proceeds. With the REAL local_ipv4 over a link-local bind this
    # raised CdcDeployError at 0.1.503 ("this app's address 169.254.172.2 is not in it").
    _link_local_socket(monkeypatch)
    handle = _FakeHandle()
    deployer = _FakeDeployer(
        connector_states={SRC: ["CREATING", "RUNNING"], SINK: ["CREATING", "RUNNING"]},
        discovery_params={"HostSubnetCidr": cidr},
    )
    seed_calls: list[dict] = []
    _run_start_external(handle, deployer, seed_calls)
    # Counts, not "no exception": a no-raise assertion cannot tell "proceeded" from
    # "returned early".
    assert len(seed_calls) == 1
    assert len(deployer.updates) == 1


def test_external_seed_honours_an_explicitly_configured_host_cidr(monkeypatch) -> None:
    # A wrong-but-ROUTABLE own address (bridge-mode ECS, a multi-homed VPN laptop, a
    # multi-ENI instance) is the case the address-class guard cannot catch. An operator
    # who set the env var to exactly what the stack admits has attested to this host's
    # network, and that attestation outranks an address heuristic.
    from types import SimpleNamespace

    import dsql_migrator.config as _config
    import dsql_migrator.core.ec2_metadata as _em

    monkeypatch.setattr(_em, "local_ipv4", lambda: "172.17.0.5")

    def _cfg(cidr):
        return lambda *_a, **_k: SimpleNamespace(cdc_host_subnet_cidr=cidr)

    monkeypatch.setattr(_config, "load_config", _cfg("10.0.11.0/24"))
    deployer = _FakeDeployer(
        connector_states={SRC: ["CREATING", "RUNNING"], SINK: ["CREATING", "RUNNING"]},
        discovery_params={"HostSubnetCidr": "10.0.11.0/24"},
    )
    seed_calls: list[dict] = []
    _run_start_external(_FakeHandle(), deployer, seed_calls)
    assert len(seed_calls) == 1 and len(deployer.updates) == 1

    # PAIRED negative -- the trap: without it, `admitted != attested` could be replaced
    # by an unconditional "never refuse" and this test would still pass, silently
    # deleting the gate that protects an adopted stack.
    monkeypatch.setattr(_config, "load_config", _cfg(""))
    deployer2 = _FakeDeployer(
        connector_states={SRC: ["CREATING", "RUNNING"], SINK: ["CREATING", "RUNNING"]},
        discovery_params={"HostSubnetCidr": "10.0.11.0/24"},
    )
    with pytest.raises(CdcDeployError) as exc:
        _run_start_external(_FakeHandle(), deployer2, [])
    # The refusal leads with the CHEAP remedy, not "delete and re-deploy".
    assert "ConnectorSecurityGroup" in str(exc.value)
    assert deployer2.updates == []


# --- The upload set must match the stack the deploy is about to create ---------
# A PostgreSQL cdc-stack references NEITHER MySQL artifact (DebeziumSourcePlugin is
# Condition IsMySqlSource; DeploySeederFunction ANDs IsMySqlSource), so uploading them
# is work whose result nothing can read -- and it put a MySQL plugin line at the top of
# every PostgreSQL deploy log. A LIVE deploy cannot catch a wrong-engine regression: the
# four object keys depend only on the artifacts' content and uploads skip on match, so in
# any account that ever ran a MySQL deploy of this build all four objects already exist
# and a wrong set still works. This test is the only detector.

# The content-addressed keys (G25) of _run_infra's size-0 artifacts.
_CONTENT_DIR = f"cdc-plugins/{_EMPTY_SHA256[:16]}/"
_MYSQL_PLUGIN = _CONTENT_DIR + "debezium-mysql-plugin.zip"
_PG_PLUGIN = _CONTENT_DIR + "debezium-postgres-plugin.zip"
_SINK_PLUGIN = _CONTENT_DIR + "dsql-sink-connector.zip"
_SEEDER = _CONTENT_DIR + "offset-seeder-lambda.zip"


def _pg_infra_params():
    from tests.test_cdc_postgres import _pg_infra

    return _pg_infra()


@pytest.mark.parametrize("fresh_bucket", [False, True])
def test_the_infra_deploy_uploads_exactly_the_artifacts_its_stack_references(
    fresh_bucket,
) -> None:
    expected = {
        "postgres": {_PG_PLUGIN, _SINK_PLUGIN},
        "mysql": {_MYSQL_PLUGIN, _SINK_PLUGIN, _SEEDER},
    }
    for engine, params in (("postgres", _pg_infra_params()), ("mysql", _infra_params())):
        s3 = _FakeS3(absent=fresh_bucket)
        logs, on_log = _logs()
        deployer = _FakeDeployer(stack_statuses=("CREATE_IN_PROGRESS", "CREATE_COMPLETE"))
        _run_infra(
            _FakeHandle(), deployer, on_log, s3_client=s3,
            stack_name=STACK, template_body="T", params=params,
            create_timeout_seconds=5.0, poll_interval_seconds=0.0,
        )
        # EXACT set equality both ways: a superset means pointless work and a wrong log
        # line, a subset means a CustomPlugin FileKey with no object behind it.
        touched = {k for m, k in s3.keys if m == "head_object"}
        assert touched == expected[engine], (engine, fresh_bucket)
        if fresh_bucket:
            assert {k for m, k in s3.keys if m == "put_object"} == expected[engine]

        # The submitted cdc-stack params may name ONLY artifacts that were uploaded.
        _, created = deployer.created[0]
        pdict = dict(created)
        named = {
            pdict.get(k, "")
            for k in (
                "DebeziumPluginS3Key",
                "DebeziumPostgresPluginS3Key",
                "DsqlSinkPluginS3Key",
                "LambdaSeederS3Key",
            )
        } - {""}
        assert named == expected[engine], (engine, named)
        # A PostgreSQL stack must leave the seeder key EMPTY -- that is what keeps the
        # template's Fn::Equals [LambdaSeederS3Key, ""] truthful, and it falls out of
        # PluginUploadResult returning "" for a key it did not upload, with no
        # engine-awareness needed in _patch_plugin_params at all.
        if engine == "postgres":
            assert pdict.get("LambdaSeederS3Key", "") == ""
            assert pdict["DebeziumPostgresPluginS3Key"] == _PG_PLUGIN
            assert pdict.get("DebeziumPluginS3Key", "") == ""
        else:
            assert pdict["LambdaSeederS3Key"] == _SEEDER
            assert pdict["DebeziumPluginS3Key"] == _MYSQL_PLUGIN

        # The log explains the absence instead of silently omitting it.
        joined = "\n".join(logs)
        if engine == "postgres":
            assert "Not uploading" in joined
            # Named by file name: a skipped artifact is never hashed, so it has no key.
            assert "debezium-mysql-plugin.zip" in joined
            assert "offset-seeder-lambda.zip" in joined
            assert "a PostgreSQL source does not use them" in joined
            # ...and never claims the MySQL plugin was handled.
            assert f"{_MYSQL_PLUGIN}: already up to date" not in joined
            assert _MYSQL_PLUGIN not in joined and _SEEDER not in joined
        else:
            assert "debezium-postgres-plugin.zip" in joined
            assert "a MySQL source does not use it" in joined
            assert _PG_PLUGIN not in joined


def _pg_teardown_params(**over):
    p = {
        "EngineType": "postgres",
        "SourceDbHostname": "src.abc.us-east-1.rds.amazonaws.com",
        "SourceDbPort": "5432",
        "PgDatabaseName": "app",
        "PgSlotName": "dsqlmig_s1",
        "PgPublicationName": "dsqlmig_p1",
    }
    p.update(over)
    return p


def test_the_teardown_slot_drop_uses_the_session_credentials_first(monkeypatch) -> None:
    """The teardown must not depend on a permission the app's identity does not have.

    Live teardown of a PostgreSQL stack: "WARNING: could not drop the PostgreSQL replication
    slot ...: Access denied reading the secret." -- and the very next line scheduled that same
    secret for deletion. The role could Create, Put, Describe, Restore and DELETE the
    tool-managed CDC secret but not READ it, so the only credential path the drop had was
    closed. The session's own source password is already in this process's memory (the
    operator typed it to connect), needs no IAM at all, and is now tried first.
    """
    from dsql_migrator.core import cdc_deployer

    from dsql_migrator.core import secrets as _secrets

    def _no_secrets(*_a, **_k):  # any secret read must NOT happen
        raise AssertionError("the slot drop must not need a secret when creds are in hand")

    monkeypatch.setattr(_secrets, "resolve_source_secret", _no_secrets)
    used: dict = {}

    class _Conn:
        def __enter__(self):
            return self

        def __exit__(self, *exc):
            return False

    class _Eng:
        def connect(self):
            return _Conn()

        def dispose(self):
            return None

    from dsql_migrator.core import cdc_pg_slot

    monkeypatch.setattr(
        cdc_pg_slot, "build_pg_source_write_engine",
        lambda cfg, pw: used.setdefault("creds", (cfg.username, pw)) and _Eng() or _Eng(),
    )
    monkeypatch.setattr(
        cdc_pg_slot, "deprovision_pg_replication",
        lambda *_a, **_k: used.setdefault("dropped", True),
    )

    logs: list = []

    class _Driver:
        def log(self, msg):
            logs.append(msg)

    ok = cdc_deployer._drop_pg_source_replication(
        _Driver(),
        stack_name="dsql-cdc-stack",
        stack_params=_pg_teardown_params(),
        region="us-east-2",
        aws_profile=None,
        source_credentials=("app_user", "s3cret"),
        # Entered for this server: no AWS call decides that it may go there.
        source_identity=(_pg_teardown_params()["SourceDbHostname"], 5432, "app"),
    )
    assert ok is True
    assert used.get("dropped") is True
    username, password = used["creds"]
    assert username == "app_user"
    # The write engine takes a SecretValue and calls reveal() on it, so a plain str raised
    # `'str' object has no attribute 'reveal'` and FAILED THE WHOLE TEARDOWN -- leaving the
    # cdc-stack up and the replication slot still pinning source WAL. Asserting the wrapper
    # (not the raw string) is what pins the contract both ends actually share.
    from dsql_migrator.config import SecretValue

    assert isinstance(password, SecretValue), type(password)
    assert password.reveal() == "s3cret"
    # Property 7: the password must never reach a log line -- and the wrapper is what makes
    # that hold by construction, since its repr/str are masked.
    assert not any("s3cret" in m for m in logs), logs
    assert "s3cret" not in f"{password}" and "s3cret" not in repr(password)


def test_the_teardown_reports_whether_the_slot_survived(monkeypatch) -> None:
    """A failed drop must be visible to the caller, not just printed.

    The teardown kept the source-credentials secret's deletion unconditional, so the only
    stored credentials that could drop a WAL-pinning slot were destroyed one second after the
    operator was told to go and use them.
    """
    from dsql_migrator.core import cdc_deployer
    from dsql_migrator.core import secrets as _secrets
    from dsql_migrator.core.secrets import SecretResolutionError, cdc_source_secret_name

    logs: list = []
    reads: list = []

    class _Driver:
        def log(self, msg):
            logs.append(msg)

    def _unreachable(name, _profile, region=None):
        reads.append(name)
        raise SecretResolutionError("Could not reach Secrets Manager.")

    # Imported locally by the teardown, so patch the source module.
    monkeypatch.setattr(_secrets, "resolve_source_secret", _unreachable)
    serve(monkeypatch, instances=[(_pg_teardown_params()["SourceDbHostname"], "postgres")])

    # No credentials and an unreachable secret -> the drop fails and says so.
    ok = cdc_deployer._drop_pg_source_replication(
        _Driver(),
        stack_name="dsql-cdc-stack",
        stack_params=_pg_teardown_params(SourceSecretArn=""),
        region=None,
        aws_profile=None,
    )
    assert ok is False
    assert reads == [cdc_source_secret_name("dsql-cdc-stack")]
    joined = " ".join(logs)
    assert "could not drop the PostgreSQL replication slot" in joined
    # The manual remedy must carry BOTH statements the operator needs.
    assert "pg_drop_replication_slot" in joined
    assert "DROP PUBLICATION" in joined


def test_a_failed_secret_read_is_not_reported_as_the_secret_being_absent(monkeypatch) -> None:
    """"Tool-managed source secret absent" was a misdiagnosis of AccessDenied.

    resolve_source_secret funnels every boto failure -- including AccessDenied -- into
    SecretResolutionError, and the caller printed "absent". The log then proved it existed by
    deleting it seconds later. Saying which of the two happened is what sends the operator to
    the right fix (an IAM grant, not a redeploy).
    """
    from dsql_migrator.core import cdc_deployer
    from dsql_migrator.core.secrets import SecretResolutionError

    calls: list = []

    def _resolve(name, _profile, region=None):
        calls.append(name)
        raise SecretResolutionError("Access denied reading the secret.")

    from dsql_migrator.core import secrets as _secrets

    # The function imports resolve_source_secret LOCALLY, so patching cdc_deployer's
    # attribute is inert -- patch the source module (proven: the first version of this test
    # silently exercised the real function).
    monkeypatch.setattr(_secrets, "resolve_source_secret", _resolve)
    serve(monkeypatch, instances=[(_pg_teardown_params()["SourceDbHostname"], "postgres")])
    logs: list = []

    class _Driver:
        def log(self, msg):
            logs.append(msg)

    cdc_deployer._drop_pg_source_replication(
        _Driver(),
        stack_name="dsql-cdc-stack",
        stack_params=_pg_teardown_params(SourceSecretArn="arn:aws:secretsmanager:x:1:secret:s"),
        region="us-east-2",
        aws_profile=None,
    )
    joined = " ".join(logs)
    assert "absent" not in joined, joined
    assert "Could not read the tool-managed source secret" in joined
    assert "Access denied" in joined
    # It still TRIED the stack's own secret as the fallback.
    assert len(calls) == 2, calls


def test_a_failed_external_seed_points_at_retry_not_at_correct_configuration() -> None:
    """The generic seed-failure branch must not assert the three static preconditions.

    It catches ANY exception, and the seed already exhausts a ~14-minute broker wait before
    giving up -- that exhaustion path (CdcSeedError) is the one entitled to say "the path is
    the likely cause", and it does. Asserting it here sent a live operator auditing a VPC, a
    security group and an IAM policy that were all verified correct afterwards: the real
    cause was an MSK Serverless cluster minutes old whose brokers were not yet accepting a
    SASL/IAM handshake, and the identical code bootstrapped in 0.17s once they were.

    So the message must lead with "nothing was created, retry is safe" and name warm-up,
    while still keeping the path as the fallback suspect.
    """
    from types import SimpleNamespace

    from dsql_migrator.core.cdc_deployer import CdcDeployError, _run_external_seed

    logs: list[str] = []

    def boom(**_kw):
        raise RuntimeError("KafkaTimeoutError: Unable to bootstrap from boot-x:9098")

    with pytest.raises(CdcDeployError) as excinfo:
        _run_external_seed(
            stack_name="dsql-cdc-stack",
            bootstrap="boot-x:9098",
            region="us-east-1",
            params=SimpleNamespace(filled={"SinkTopics": "app.t", "TopicPrefix": "pfx"}),
            # Empty HostSubnetCidr -> the admission gate proceeds (it refuses only on a
            # certainty), which is what puts us in the branch under test.
            discovery=SimpleNamespace(current_parameters={}),
            watermark=None,
            src_name="src",
            driver=SimpleNamespace(log=logs.append),
            seed_fn=boom,
        )
    msg = str(excinfo.value)
    # The underlying failure is still reported verbatim.
    assert "Unable to bootstrap" in msg
    # What the operator should DO comes first, and it is cheap.
    assert "No connectors were created" in msg
    assert "can simply be retried" in msg
    assert "a retry is usually all this needs" in msg
    # The actual common cause is named.
    assert "ACTIVE before its brokers" in msg
    # The three static conditions survive, but CONDITIONALLY -- not as the opening verdict.
    path_at = msg.index("must run inside the cdc-stack VPC")
    assert msg.index("retried") < path_at, "retry advice must precede the path audit"
    assert "If retrying keeps failing" in msg


def test_start_repairs_the_publication_before_it_can_create_the_connector() -> None:
    """The repair must run in run_cdc_start, BEFORE the update that creates the connector.

    This is the wiring the live defect turned on. On the `initial`-snapshot routes DEBEZIUM
    creates the publication (publication.autocreate.mode=filtered) at PostgreSQL's default
    publish_via_partition_root=false, which it offers no property to change -- and then
    pgoutput names every change after the LEAF partition while table.include.list names the
    collapsed PARENT, so the connector filters out and DISCARDS every change to a
    partitioned table: RUNNING, empty DLQ, no rows. Once the connector exists it is too
    late to pre-empt, so ORDER is the assertion, not just presence.

    Held structurally because the call site is what shipped untested: a primitive nothing
    calls is dead code, and asserting only the primitive is what let this reach production.
    """
    import ast
    import inspect

    from dsql_migrator.core import cdc_deployer

    src = inspect.getsource(cdc_deployer.run_cdc_start)
    assert "_repair_publication_via_partition_root(" in src, (
        "run_cdc_start must repair the publication; a primitive nothing calls is dead code"
    )
    assert src.index("_repair_publication_via_partition_root(") < src.index(
        "submit_update("
    ), "the repair must precede the update that can create the source connector"

    # It must be reachable with what a Start actually has: the credentials are OPTIONAL
    # (never persisted -- Property 7), so the signature must accept them and default them.
    sig = inspect.signature(cdc_deployer.run_cdc_start)
    for name in ("pg_source_config", "pg_source_password"):
        assert name in sig.parameters, name
        assert sig.parameters[name].default is None, f"{name} must be optional"

    # ...and the UI Start worker must actually pass them, from the session, for PostgreSQL.
    from dsql_migrator.ui.data_migration import _cdc_ui

    ui_src = inspect.getsource(_cdc_ui._start_cdc_deploy)
    tree = ast.parse(ui_src.strip())
    passed = {
        kw.arg: ast.unparse(kw.value)
        for node in ast.walk(tree)
        if isinstance(node, ast.Call)
        and isinstance(node.func, ast.Name)
        and node.func.id == "run_cdc_start"
        for kw in node.keywords
    }
    assert passed, "run_cdc_start is not called from _start_cdc_deploy"
    assert "pg_source_config" in passed and "pg_source_password" in passed, passed
    assert "source_password" in passed["pg_source_password"]


def test_the_publication_repair_never_fails_a_start() -> None:
    """A repair that cannot run must WARN, not block — and must name the manual statement.

    Absent credentials are normal (never persisted, Property 7, so a restored session has
    none), and the CDC user may not own the publication. Refusing the Start there would
    block a migration that works for every non-partitioned table, which is the worse
    defect; the same contract the Delete path uses for the slot drop.
    """
    from types import SimpleNamespace

    from dsql_migrator.core.cdc_deployer import _repair_publication_via_partition_root

    logs: list[str] = []
    driver = SimpleNamespace(log=logs.append)
    params = SimpleNamespace(filled=[("PgPublicationName", "dbz_pub")])
    discovery = SimpleNamespace(current_parameters={})

    # No credentials -> warn, name the consequence AND the one manual statement.
    _repair_publication_via_partition_root(
        params=params, discovery=discovery,
        source_config=None, source_password=None, driver=driver,
    )
    warned = " ".join(logs)
    assert "WARNING" in warned
    assert "PARTITIONED" in warned
    assert 'ALTER PUBLICATION "dbz_pub" SET (publish_via_partition_root = true)' in warned

    # MySQL (no publication name anywhere) -> completely silent, no warning to ignore.
    logs.clear()
    _repair_publication_via_partition_root(
        params=SimpleNamespace(filled=[]), discovery=SimpleNamespace(current_parameters={}),
        source_config=None, source_password=None, driver=driver,
    )
    assert logs == []

    # A connect/permission failure is also advisory, never fatal.
    logs.clear()
    boom = SimpleNamespace(source_type=None)
    _repair_publication_via_partition_root(
        params=params, discovery=discovery,
        source_config=boom, source_password="pw", driver=driver,
    )
    assert any("WARNING" in m for m in logs)
    assert any("publish_via_partition_root = true" in m for m in logs)


def test_the_session_credential_helper_handles_the_secret_wrapper_it_is_given() -> None:
    """The reported teardown failure: `'SecretValue' object has no attribute 'strip'`.

    `session.source_password` is a SecretValue, whose whole point is that it does NOT behave
    like a str -- it exposes only `reveal()` so a credential cannot be interpolated into a log
    line by accident (Property 7). Treating it as one raised AttributeError and failed the
    whole delete: "Delete infrastructure failed … you may need to delete the stack from the
    CloudFormation console", leaving the cdc-stack up AND the replication slot pinning source
    WAL -- the exact outcome this helper exists to prevent.
    """
    from types import SimpleNamespace

    from dsql_migrator.config import SecretValue
    from dsql_migrator.ui.data_migration._cdc_ui import _session_source_credentials

    session = SimpleNamespace(
        source_config=SimpleNamespace(username="app_user"),
        source_password=SecretValue("s3cret"),
    )
    assert _session_source_credentials(session) == ("app_user", "s3cret")

    # The fallbacks that must stay silent rather than raise: no session, no password, and a
    # blank/whitespace password (a restored session whose password was not re-entered, or a
    # Secrets-Manager-auth source) -- each returns None so the caller uses the secrets path.
    assert _session_source_credentials(None) is None
    assert _session_source_credentials(
        SimpleNamespace(source_config=None, source_password=None)
    ) is None
    assert _session_source_credentials(
        SimpleNamespace(source_config=None, source_password=SecretValue("   "))
    ) is None


def _run_start_external_with_resources(admitted, own_ip, monkeypatch, seed_calls, *, resources):
    import dsql_migrator.core.ec2_metadata as _em

    monkeypatch.setattr(_em, "local_ipv4", lambda: own_ip)
    monkeypatch.delenv("DSQL_MIGRATOR_CDC_HOST_SUBNET_CIDR", raising=False)
    deployer = _FakeDeployer(
        connector_states={SRC: ["CREATING", "RUNNING"], SINK: ["CREATING", "RUNNING"]},
        discovery_params={"HostSubnetCidr": admitted},
    )
    deployer.stack_has_resource = lambda _stack, logical_id: resources(logical_id)
    _run_start_external(_FakeHandle(), deployer, seed_calls)
    return deployer


def test_a_stack_still_carrying_the_legacy_bastion_rule_admits_that_range(monkeypatch) -> None:
    """Review of 3dd968e: a stack deployed BEFORE the rule was removed still admits
    172.31.0.0/20 until a Start updates its template -- and the gate runs BEFORE that
    update, so refusing there would wedge every Start."""
    seed_calls: list[dict] = []
    _run_start_external_with_resources("172.31.16.0/20", "172.31.5.9", monkeypatch, seed_calls,
                                       resources=lambda lid: lid == "ConnectorBastionDiagnosticsIngress")
    assert len(seed_calls) == 1
    # Unreadable resources (None): not a certainty -> proceed (the gate refuses only on one).
    seed_calls.clear()
    _run_start_external_with_resources("172.31.16.0/20", "172.31.5.9", monkeypatch, seed_calls,
                                       resources=lambda lid: None)
    assert len(seed_calls) == 1


def test_a_stack_without_the_legacy_rule_refuses_with_a_remedy_that_works(monkeypatch) -> None:
    seed_calls: list[dict] = []
    with pytest.raises(CdcDeployError) as exc:
        _run_start_external_with_resources("172.31.16.0/20", "172.31.5.9", monkeypatch, seed_calls,
                                           resources=lambda lid: False)
    msg = str(exc.value)
    assert seed_calls == []
    # The only in-app bypass the gate honours is the attestation; name it.
    assert "DSQL_MIGRATOR_CDC_HOST_SUBNET_CIDR=172.31.16.0/20" in msg
    assert "start again" not in msg


# ---------------------------------------------------------------------------
# G5: MySQL schema-history replay failures get named (recovery-mode replay)
# ---------------------------------------------------------------------------

_COLUMN_SIZE_LINE = (
    "ERROR Error processing UPDATE of row in app.orders because it's different column "
    "size with internal schema size 4, but UPDATE size 3, restart connector with schema "
    "recovery mode."
)
_RENAME_LINE = (
    "ERROR Trying to change column note in app.audit table, which does not exist. Query: "
    "ALTER TABLE audit RENAME COLUMN note TO memo"
)
_HISTORY_MISSING_LINE = (
    "ERROR The db history topic is missing. You may attempt to recover it by reconfiguring "
    "the connector to recovery."
)
_UNKNOWN_SCHEMA_LINE = (
    "ERROR Encountered change event 'Event{...}' at offset {...} for table app.orders whose "
    "schema isn't known to this connector. One possible cause is an incomplete database "
    "schema history topic."
)


def test_each_schema_history_signature_maps_to_its_guidance() -> None:
    from dsql_migrator.core.cdc_deployer import _diagnose_connector_log

    d1 = _diagnose_connector_log(SRC, _COLUMN_SIZE_LINE)
    assert d1 is not None and "column count does not match" in d1
    d2 = _diagnose_connector_log(SRC, _RENAME_LINE)
    assert d2 is not None and "could not replay a column rename" in d2
    assert "ANY table of the source server" in d2
    d3 = _diagnose_connector_log(SRC, _HISTORY_MISSING_LINE)
    assert d3 is not None and "schema history for this stack is missing" in d3
    d4 = _diagnose_connector_log(SRC, _UNKNOWN_SCHEMA_LINE)
    assert d4 is not None and "does not hold" in d4
    for guidance in (d1, d2):
        # Debezium's own advice ("restart ... with schema recovery mode") is what replays
        # the failure: the guidance must route to a new start point, never to a restart.
        assert "Start CDC again" not in guidance
        assert "Fetch current position" in guidance
        assert "Drop & reload" in guidance
        assert "Retry CDC" in guidance  # named as a dead end, not as a remedy


def test_recoverys_own_history_missing_info_line_is_not_a_failure() -> None:
    from dsql_migrator.core.cdc_deployer import _diagnose_connector_log

    info = (
        "INFO The db-history topic is missing but we are in recovery snapshot mode. "
        "Attempting to snapshot the current schema and then begin reading the redo log "
        "from the last recorded offset."
    )
    assert _diagnose_connector_log(SRC, info) is None


def test_a_replay_failure_wins_over_a_transient_link_error_in_the_same_tail() -> None:
    from dsql_migrator.core.cdc_deployer import _diagnose_connector_log

    tail = (
        "WARN com.mysql.cj.jdbc.exceptions.CommunicationsException: Communications link "
        f"failure\n{_COLUMN_SIZE_LINE}"
    )
    guidance = _diagnose_connector_log(SRC, tail)
    assert guidance is not None and "column count does not match" in guidance


def test_the_connection_test_needle_stays_last_and_the_new_ones_precede_link_failure() -> None:
    from dsql_migrator.core.cdc_deployer import _CONNECTOR_LOG_DIAGNOSES

    needles = [n for n, _g in _CONNECTOR_LOG_DIAGNOSES]
    assert needles[-1] == "failed testing connection"
    link = needles.index("communications link failure")
    for needle in (
        "internal schema size",
        "trying to change column",
        "db history topic is missing",
        "isn't known to this connector",
    ):
        assert needles.index(needle) < link


def test_only_the_two_schema_history_diagnoses_flag_a_missing_history() -> None:
    from dsql_migrator.core.cdc_deployer import (
        _diagnose_connector_log,
        is_schema_history_failure,
    )

    assert is_schema_history_failure(_diagnose_connector_log(SRC, _HISTORY_MISSING_LINE))
    assert is_schema_history_failure(_diagnose_connector_log(SRC, _UNKNOWN_SCHEMA_LINE))
    assert not is_schema_history_failure(_diagnose_connector_log(SRC, _COLUMN_SIZE_LINE))
    assert not is_schema_history_failure(_diagnose_connector_log(SRC, _RENAME_LINE))
    assert not is_schema_history_failure("")


def test_a_failed_connector_with_a_replay_signature_surfaces_it() -> None:
    handle = _FakeHandle()
    deployer = _FakeDeployer(
        connector_states={SRC: ["CREATING", "FAILED"]},
        connector_logs={SRC: _COLUMN_SIZE_LINE},
    )
    with pytest.raises(CdcDeployError) as excinfo:
        _run_start(handle, deployer)
    assert "column count does not match" in str(excinfo.value)


@pytest.mark.parametrize("mode", ["recovery", "schema_only"])
def test_run_cdc_start_logs_the_snapshot_mode_it_sends(mode) -> None:
    src = DebeziumSourceConfig(
        name="mysql-source", table_include_list=["cdc_demo.orders"], snapshot_mode=mode
    )
    sink = SinkConnectorConfig(
        name="mysql-sink", topics=["cdc_demo.orders"], dlq_topic="dsql-sink-dlq"
    )
    params = build_cdc_stack_params(src, sink, target_endpoint="ep.on.aws")
    logs: list[str] = []
    run_cdc_start(
        _FakeHandle(), stack_name=STACK, params=params, deployer=_FakeDeployer(),
        on_log=lambda ts, msg: logs.append(msg), sleep=lambda _s: None,
        connector_timeout_seconds=5.0, poll_interval_seconds=0.0,
    )
    assert any(line.startswith(f"Source connector snapshot.mode={mode} (") for line in logs)


def test_the_history_diagnoses_say_to_remove_surviving_connectors_first() -> None:
    # A schema_only resume whose source goes FAILED after the stack settled leaves the
    # connectors in place, and a Start or Retry on them keeps schema_only: "Start CDC
    # again" alone looped. Both history diagnoses name the removal first.
    from dsql_migrator.core.cdc_deployer import _diagnose_connector_log, is_schema_history_failure

    for line in (_HISTORY_MISSING_LINE, _UNKNOWN_SCHEMA_LINE):
        guidance = _diagnose_connector_log(SRC, line)
        assert "Stop CDC" in guidance and "Clean up leftover connector" in guidance
        assert "keeps their snapshot mode and fails the same way" in guidance
        assert is_schema_history_failure(guidance)  # the flag's marker is kept


def test_a_history_failure_after_the_stack_settled_names_the_removal() -> None:
    handle = _FakeHandle()
    deployer = _FakeDeployer(
        connector_states={SRC: ["CREATING", "FAILED"]},
        connector_logs={SRC: _HISTORY_MISSING_LINE},
    )
    with pytest.raises(CdcDeployError) as excinfo:
        _run_start(handle, deployer)
    msg = str(excinfo.value)
    assert "schema history for this stack is missing" in msg
    assert "Stop CDC" in msg and "Clean up leftover connector" in msg


def test_the_manual_route_in_the_replay_diagnoses_says_a_reload_resets_it() -> None:
    # Their Manual route reloads with "Drop & reload", which resets a Full load + CDC
    # start point to Automatic -- the watermark the stack already holds, so the next Start
    # resumes unchecked and replays the same failure unless Manual is chosen again.
    from dsql_migrator.core.cdc_deployer import _diagnose_connector_log

    for line in (_COLUMN_SIZE_LINE, _RENAME_LINE, _UNKNOWN_SCHEMA_LINE):
        guidance = _diagnose_connector_log(SRC, line)
        assert "back to Automatic, so choose Manual again" in guidance


# ---------------------------------------------------------------------------
# G7: a DDL statement Debezium's MySQL grammar cannot parse stops the source for good
# ---------------------------------------------------------------------------

# A streaming failure as the worker log carries it (ParsingErrorListener's literal, from the
# shipped debezium-connector-mysql 2.7.4 bytecode), ending on an unrelated INFO line -- the
# line the unmatched-log excerpt used to repeat as "the cause".
_G7_STREAMING_TAIL = "\n".join([
    f"[Worker-0a1] [2026-10-03 01:02:03,456] ERROR [{SRC}|task-0] Error during binlog "
    "processing. Last offset stored = {file=mysql-bin-changelog.000123, pos=4100}, binlog "
    "reader near position = mysql-bin-changelog.000123/4567 "
    "(io.debezium.connector.binlog.BinlogStreamingChangeEventSource:1225)",
    f"[Worker-0a1] [2026-10-03 01:02:03,457] ERROR [{SRC}|task-0] Producer failure "
    "(io.debezium.pipeline.ErrorHandler:52)",
    "[Worker-0a1] io.debezium.DebeziumException: Error processing binlog event",
    "[Worker-0a1] \tat io.debezium.connector.binlog.BinlogStreamingChangeEventSource"
    ".handleEvent(BinlogStreamingChangeEventSource.java:592)",
    "[Worker-0a1] Caused by: io.debezium.text.ParsingException: DDL statement couldn't be "
    "parsed. Please open a Jira issue with the statement 'CREATE PROCEDURE p() BEGIN "
    "SELECT 'secret-ish'; END'",
    "[Worker-0a1] mismatched input 'FOO' expecting {...}",
    f"[Worker-0a1] [2026-10-03 01:02:04,000] INFO [{SRC}|task-0] App info kafka.producer "
    f"for connector-producer-{SRC}-0 unregistered",
])

_G7_SNAPSHOT_TAIL = "\n".join([
    f"[Worker-0a1] [2026-10-03 01:02:03,456] ERROR [{SRC}|task-0] Error during snapshot "
    "(io.debezium.relational.RelationalSnapshotChangeEventSource:120)",
    "[Worker-0a1] io.debezium.text.ParsingException: DDL statement couldn't be parsed. "
    "Please open a Jira issue with the statement 'CREATE TABLE `orders` ('",
    "[Worker-0a1] no viable alternative at input 'CREATE TABLE `orders` ('",
])


def test_an_unparseable_binlog_ddl_is_diagnosed_with_a_masked_statement() -> None:
    from dsql_migrator.core.cdc_deployer import _diagnose_connector_log
    from dsql_migrator.ui.cdc_start_point_gate import RELOAD_RESETS_MANUAL

    guidance = _diagnose_connector_log(SRC, _G7_STREAMING_TAIL)
    assert guidance is not None
    assert "could not parse a DDL statement" in guidance
    assert 'It begins "CREATE PROCEDURE p() BEGIN SELECT \'?\'; END"' in guidance
    # The statement's literal is a value: hidden. The irrelevant last line is not "the cause".
    assert "secret-ish" not in guidance
    assert "App info kafka.producer" not in guidance
    assert "mismatched input" not in guidance  # the ANTLR detail line is never quoted
    for phrase in (
        "Retry CDC", "Fetch current position", "Drop & reload", "near position",
        "back to Automatic, so choose Manual again",
    ):
        assert phrase in guidance, phrase
    # Starting again replays the statement: never recommended.
    assert "Start CDC again" not in guidance
    # The Manual route carries the gate's own sentence verbatim (core cannot import it).
    assert RELOAD_RESETS_MANUAL in guidance


def test_the_multiple_parsing_errors_form_is_diagnosed_too() -> None:
    from dsql_migrator.core.cdc_deployer import _diagnose_connector_log

    tail = (
        "ERROR Error during binlog processing. Last offset stored = {...}\n"
        "io.debezium.text.MultipleParsingExceptions: Multiple parsing errors\n"
        "io.debezium.text.ParsingException: DDL statement couldn't be parsed. Please open "
        "a Jira issue with the statement 'ALTER TABLE t ADD CONSTRAINT c CHECK (a > 0) "
        "NOT ENFORCED'\n"
        "extraneous input 'ENFORCED'"
    )
    guidance = _diagnose_connector_log(SRC, tail)
    assert guidance is not None
    assert "could not parse a DDL statement in the source's binary log" in guidance
    assert 'It begins "ALTER TABLE t ADD CONSTRAINT c CHECK (a > 0) NOT ENFORCED"' in guidance


def test_an_unparseable_table_definition_gets_the_snapshot_variant() -> None:
    from dsql_migrator.core.cdc_deployer import (
        DEFINITION_SNAPSHOT_MARK,
        _diagnose_connector_log,
    )

    guidance = _diagnose_connector_log(SRC, _G7_SNAPSHOT_TAIL)
    assert guidance is not None
    assert DEFINITION_SNAPSHOT_MARK in guidance
    assert "EVERY table" in guidance and "Full load only" in guidance
    assert "CREATE TABLE `orders` (" in guidance
    # No start point can help a table definition the grammar rejects.
    assert "Fetch current position" not in guidance
    assert "Start CDC again" not in guidance
    # The more RECENT marker decides: an older snapshot error, then a streaming one.
    newer_streaming = (
        "ERROR Error during snapshot\n"
        + "ERROR Error during binlog processing. Last offset stored = {...}\n"
        + "ParsingException: DDL statement couldn't be parsed. Please open a Jira issue "
        "with the statement 'DROP TRIGGER x'"
    )
    streaming = _diagnose_connector_log(SRC, newer_streaming)
    assert streaming is not None and DEFINITION_SNAPSHOT_MARK not in streaming
    assert "Fetch current position" in streaming
    # The binlog reader's other marker counts as streaming too.
    newer_event = (
        "ERROR Error during snapshot\n"
        "io.debezium.DebeziumException: Error processing binlog event\n"
        "ParsingException: DDL statement couldn't be parsed. Please open a Jira issue "
        "with the statement 'DROP TRIGGER x'"
    )
    event = _diagnose_connector_log(SRC, newer_event)
    assert event is not None and DEFINITION_SNAPSHOT_MARK not in event
    # NEITHER marker (pushed out of the bounded tail, say): the recoverable streaming
    # runbook, never "CDC cannot run against this source server", and no history flag.
    from dsql_migrator.core.cdc_deployer import (
        diagnose_connector_log,
        history_missing_after_failure,
    )

    bare = diagnose_connector_log(SRC, "DDL statement couldn't be parsed.")
    assert bare is not None
    assert bare.headline == "Debezium could not parse a DDL statement in the binary log"
    assert "Fetch current position" in bare.guidance
    assert DEFINITION_SNAPSHOT_MARK not in bare.guidance
    assert history_missing_after_failure("recovery", bare.guidance) is False


def test_unparseable_ddl_is_never_a_history_failure_and_sits_above_transient_needles() -> None:
    from dsql_migrator.core.cdc_deployer import (
        _CONNECTOR_LOG_DIAGNOSES,
        _UNPARSEABLE_DDL_NEEDLE,
        SCHEMA_HISTORY_MARK,
        _diagnose_connector_log,
        is_schema_history_failure,
    )

    for tail in (_G7_STREAMING_TAIL, _G7_SNAPSHOT_TAIL):
        guidance = _diagnose_connector_log(SRC, tail)
        assert guidance is not None
        assert SCHEMA_HISTORY_MARK not in guidance
        assert not is_schema_history_failure(guidance)
    needles = [n for n, _g in _CONNECTOR_LOG_DIAGNOSES]
    ddl = needles.index(_UNPARSEABLE_DDL_NEEDLE)
    assert needles.index("isn't known to this connector") < ddl
    for later in (
        "communications link failure", "access denied for user",
        "publication autocreation is disabled", "replication slot",
    ):
        assert ddl < needles.index(later), later
    assert needles[-1] == "failed testing connection"
    # The tail quotes the statement: words inside it must not pick a later entry.
    mixed = (
        "WARN com.mysql.cj.jdbc.exceptions.CommunicationsException: Communications link "
        "failure\n"
        "ERROR Error during binlog processing. Last offset stored = {...}\n"
        "ParsingException: DDL statement couldn't be parsed. Please open a Jira issue with "
        "the statement 'CREATE EVENT e DO SELECT \"Access denied for user\", "
        "\"replication slot\"'"
    )
    guidance = _diagnose_connector_log(SRC, mixed)
    assert guidance is not None and "could not parse a DDL statement" in guidance


def test_ddl_statement_head_masks_literals_and_is_bounded() -> None:
    from dsql_migrator.core.cdc_deployer import _ddl_statement_head, _diagnose_connector_log

    def head(statement: str):
        return _ddl_statement_head(
            "ParsingException: DDL statement couldn't be parsed. Please open a Jira issue "
            f"with the statement '{statement}'\nmismatched input 'x'"
        )

    user = head(
        "CREATE USER 'bob'@'%' IDENTIFIED WITH 'mysql_native_password' AS '*ABCDEF0123'"
    )
    assert user == "CREATE USER '?'@'?' IDENTIFIED WITH '?' AS '?'"
    assert "ABCDEF" not in user and "native" not in user
    assert head("ALTER TABLE `it's` ADD x INT") == "ALTER TABLE `it's` ADD x INT"
    # A backslash before the quote is ambiguous (escaped quote, or under NO_BACKSLASH_ESCAPES
    # the end of a value): still masked, and it ends the head (fail closed).
    assert head("ALTER TABLE t COMMENT 'a\\'b'") == "ALTER TABLE t COMMENT '?"
    assert head("ALTER TABLE t COMMENT 'a''b'") == "ALTER TABLE t COMMENT '?'"
    assert head('CREATE VIEW v AS SELECT "lit" FROM t') == 'CREATE VIEW v AS SELECT "?" FROM t'
    # An unterminated literal: masked, and everything after it dropped.
    assert head("ALTER TABLE t COMMENT 'never closed and more text") == (
        "ALTER TABLE t COMMENT '?"
    )
    # A multi-line statement: its first line only, never the ANTLR detail line.
    multi = _ddl_statement_head(
        "DDL statement couldn't be parsed. Please open a Jira issue with the statement "
        "'CREATE TRIGGER tr BEFORE INSERT ON t\nFOR EACH ROW SET NEW.a = 'v''\n"
        "mismatched input 'zzz'"
    )
    assert multi == "CREATE TRIGGER tr BEFORE INSERT ON t"
    assert "password=***" in head("ALTER SERVER s OPTIONS (password=hunter2)")
    assert "hunter2" not in head("ALTER SERVER s OPTIONS (password=hunter2)")
    long = head("CREATE TABLE t (" + ", ".join(f"c{i} INT" for i in range(800)) + ")")
    assert long is not None and long.endswith(" …") and len(long) <= 162
    # Just past the cap is capped too (not only a huge statement).
    near = head("ALTER TABLE t ADD " + "x" * 200 + " INT")
    assert near is not None and near.endswith(" …") and len(near) <= 162
    assert _ddl_statement_head("ParsingException with no statement marker") is None
    unmarked = _diagnose_connector_log(SRC, "DDL statement couldn't be parsed.")
    assert unmarked is not None
    assert "The connector's CloudWatch log shows the statement." in unmarked
    # The LAST statement marker in the tail is the one quoted.
    two = _diagnose_connector_log(
        SRC,
        "DDL statement couldn't be parsed. Please open a Jira issue with the statement "
        "'DROP TRIGGER first'\nDDL statement couldn't be parsed. Please open a Jira issue "
        "with the statement 'DROP TRIGGER second'",
    )
    assert two is not None and 'It begins "DROP TRIGGER second"' in two


def test_a_value_ending_in_a_backslash_never_unmasks_the_next_value() -> None:
    # Under sql_mode NO_BACKSLASH_ESCAPES 'C:\' is a complete value, and Debezium 2.7.4's
    # grammar rejects exactly these statements (so they reach the statement head). Reading
    # the backslash as an escape would end the "value" at the NEXT quote and show the
    # following COMMENT in clear.
    from dsql_migrator.core.cdc_deployer import _ddl_statement_head, _diagnose_connector_log

    def tail(statement: str) -> str:
        return (
            "ERROR Error during binlog processing. Last offset stored = {...}\n"
            "ParsingException: DDL statement couldn't be parsed. Please open a Jira issue "
            f"with the statement '{statement}'\nmismatched input 'secret'"
        )

    for statement, secret, expected in (
        (
            "ALTER TABLE t ADD COLUMN a VARCHAR(10) DEFAULT 'C:\\', ADD COLUMN b INT "
            "COMMENT 'secret comment text'",
            "secret comment text",
            "ALTER TABLE t ADD COLUMN a VARCHAR(10) DEFAULT '?",
        ),
        (
            "CREATE TABLE t9 (a VARCHAR(10) DEFAULT 'C:\\' COMMENT 'top secret note')",
            "top secret note",
            "CREATE TABLE t9 (a VARCHAR(10) DEFAULT '?",
        ),
    ):
        assert _ddl_statement_head(tail(statement)) == expected
        guidance = _diagnose_connector_log(SRC, tail(statement))
        assert guidance is not None and secret not in guidance
    # An escaped backslash (an even run) reads the same in both modes: the head goes on.
    even = _ddl_statement_head(tail("ALTER TABLE t COMMENT 'a\\\\' , MODIFY b INT COMMENT 'x'"))
    assert even == "ALTER TABLE t COMMENT '?' , MODIFY b INT COMMENT '?'"


def test_a_failed_connector_with_an_unparseable_ddl_surfaces_it_on_start() -> None:
    handle = _FakeHandle()
    deployer = _FakeDeployer(
        connector_states={SRC: ["CREATING", "FAILED"]},
        connector_logs={SRC: _G7_STREAMING_TAIL},
    )
    with pytest.raises(CdcDeployError) as excinfo:
        _run_start(handle, deployer)
    message = str(excinfo.value)
    assert "could not parse a DDL statement" in message
    assert "No known failure signature" not in message
    assert "secret-ish" not in message


def test_create_unique_index_on_unknown_table_maps_to_the_unknown_table_guidance() -> None:
    from dsql_migrator.core.cdc_deployer import (
        _diagnose_connector_log,
        is_schema_history_failure,
    )

    line = (
        "ERROR Trying to create index on non existing table app.orders.Query: CREATE "
        "UNIQUE INDEX u ON orders (a)"
    )
    guidance = _diagnose_connector_log(SRC, line)
    assert guidance == _diagnose_connector_log(SRC, _UNKNOWN_SCHEMA_LINE)
    assert "CREATE UNIQUE INDEX" in guidance
    assert is_schema_history_failure(guidance)
    for phrase in ("does not hold", "Clean up leftover connector", "back to Automatic"):
        assert phrase in guidance


def test_a_filtered_publication_failure_outranks_the_slot_needle() -> None:
    from dsql_migrator.core.cdc_deployer import (
        _CONNECTOR_LOG_DIAGNOSES,
        _diagnose_connector_log,
    )

    for failure in (
        'Unable to create filtered publication dbz_publication for "public"."orders"',
        "No table filters found for filtered publication dbz_publication",
    ):
        tail = (
            "INFO Obtained valid replication slot ReplicationSlot [active=false]\n"
            f"ERROR {failure}"
        )
        guidance = _diagnose_connector_log(SRC, tail)
        assert guidance is not None
        assert "could not create or update its PostgreSQL publication" in guidance
        assert "replication slot" not in guidance
    # "the log line above" pointed at a line no notice ever shows.
    assert not any("log line above" in g for _n, g in _CONNECTOR_LOG_DIAGNOSES)


def test_the_filtered_publication_runbook_names_the_exits_the_locked_picker_allows() -> None:
    # The table picker is locked while the cdc-stack exists (and after a Full Load or a
    # streamed CDC), so "re-run Step 1 and take it out of the selection" alone was a step
    # the UI refuses. The runbook must name the real exits, in an order that works.
    from dsql_migrator.core.cdc_deployer import diagnose_connector_log

    found = diagnose_connector_log(
        SRC, 'ERROR Unable to create filtered publication dbz for "public"."orders"'
    )
    assert found is not None
    guidance = found.guidance
    assert "Delete CDC infrastructure" in guidance and "Start over" in guidance
    assert "the table picker is locked" in guidance
    assert "and take it out of the table selection; then Stop CDC" not in guidance
    # Delete (which unlocks the picker) comes before the Step 1 re-run and the re-selection.
    assert (
        guidance.index("Delete CDC infrastructure")
        < guidance.index("re-run Step 1")
        < guidance.index("take the table out of the selection")
    )
    # Restoring the table on the source still needs only Stop CDC and Start CDC.
    assert guidance.index("Restore the table") < guidance.index("Stop CDC")


def test_link_and_auth_runbooks_say_stop_before_start() -> None:
    # Reused on Pipeline health, where the connectors still exist and the card offers only
    # Stop CDC: "then Start CDC again" named a button that is not there.
    from dsql_migrator.core.cdc_deployer import diagnose_connector_log

    for tail in (
        "[W] [ts] ERROR [c|task-0] com.mysql.cj.jdbc.exceptions.CommunicationsException: "
        "Communications link failure",
        "[W] [ts] ERROR [c|task-0] java.sql.SQLException: Access denied for user "
        "'cdc'@'10.0.1.5' (using password: YES)",
    ):
        found = diagnose_connector_log(SRC, tail, episode_only=True)
        assert found is not None
        assert "Start CDC again" not in found.guidance
        assert "Stop CDC" in found.guidance and "Start CDC" in found.guidance
        assert found.guidance.index("Stop CDC") < found.guidance.index("Start CDC")
        assert "Clean up leftover connector" in found.guidance


def test_debeziums_own_restart_bounds_the_health_path_episode() -> None:
    # debezium-core 2.7.4: "Starting ... with configuration:" is logged only by Kafka
    # Connect's first start; Debezium's own restart after a RETRIED error logs "Attempting
    # to restart task." / "Successfully restarted task", while ErrorHandler logs the retried
    # error as an ERROR "Producer failure". That recovered error must not label the death.
    from dsql_migrator.core.cdc_deployer import (
        _CONNECTOR_LOG_HEADLINES,
        _diagnose_connector_log,
        diagnose_connector_log,
    )

    w = "[Worker-0a1]"
    start = [
        f"{w} [t0] INFO [{SRC}|task-0] Starting MySqlConnectorTask with configuration: "
        "(io.debezium.connector.common.BaseSourceTask:248)",
        f"{w} [t0] INFO [{SRC}|task-0]    connector.class = io.debezium.connector.mysql.X",
    ]
    recovered_link = [
        f"{w} [t1] ERROR [{SRC}|task-0] Producer failure (io.debezium.pipeline.ErrorHandler:52)",
        f"{w} java.lang.RuntimeException: com.mysql.cj.jdbc.exceptions.CommunicationsException: "
        "Communications link failure",
        f"{w} [t1] WARN [{SRC}|task-0] Going to restart connector after 10 sec. after a "
        "retriable exception (io.debezium.connector.common.BaseSourceTask)",
        f"{w} Caused by: com.mysql.cj.jdbc.exceptions.CommunicationsException: Communications "
        "link failure",
        f"{w} [t3] INFO [{SRC}|task-0] Attempting to restart task. "
        "(io.debezium.connector.common.BaseSourceTask)",
    ]
    killed = (
        f"{w} [t3] ERROR [{SRC}|task-0] WorkerSourceTask{{id={SRC}-0}} Task threw an uncaught "
        "and unrecoverable exception. Task is being killed and will not recover until "
        "manually restarted (org.apache.kafka.connect.runtime.WorkerTask:212)"
    )

    def scoped(*lines: str):
        return diagnose_connector_log(SRC, "\n".join(lines), episode_only=True)

    access = f"{w} io.debezium.DebeziumException: Access denied for user 'cdc'@'10.0.1.5'"
    found = scoped(*start, *recovered_link, killed, access)
    assert found is not None
    assert found.headline == _CONNECTOR_LOG_HEADLINES["access denied for user"]
    # A death no needle matches: the generic row, not the recovered link failure's runbook.
    gone = (
        f"{w} io.debezium.DebeziumException: The connector is trying to read binlog starting "
        "at file=mysql-bin-changelog.000200, pos=4, but this is no longer available"
    )
    assert scoped(*start, *recovered_link, killed, gone) is None
    # The restart itself dies of the link: still found.
    link = scoped(
        *start, *recovered_link, killed,
        f"{w} io.debezium.DebeziumException: Error reading MySQL variables: Communications "
        "link failure",
    )
    assert link is not None
    assert link.headline == _CONNECTOR_LOG_HEADLINES["communications link failure"]
    # "Successfully restarted task", then a DDL the grammar rejects: the DDL is the cause.
    ddl = scoped(
        *start, *recovered_link[:-1],
        f"{w} [t4] INFO [{SRC}|task-0] Successfully restarted task "
        "(io.debezium.connector.common.BaseSourceTask)",
        *_G7_STREAMING_TAIL.splitlines(),
    )
    assert ddl is not None
    assert ddl.headline == "Debezium could not parse a DDL statement in the binary log"
    # The Start CDC path still reads the whole tail, unchanged (first match wins).
    whole = "\n".join([*start, *recovered_link, killed, access])
    assert "could not reach the source MySQL" in (_diagnose_connector_log(SRC, whole) or "")


def test_every_needle_has_a_short_headline() -> None:
    from dsql_migrator.core.cdc_deployer import (
        _CONNECTOR_LOG_DIAGNOSES,
        _CONNECTOR_LOG_HEADLINES,
        _UNPARSEABLE_DEFINITION_HEADLINE,
        diagnose_connector_log,
    )

    from dsql_migrator.ui.data_migration._models import connector_health_rows

    needles = [n for n, _g in _CONNECTOR_LOG_DIAGNOSES]
    assert set(needles) == set(_CONNECTOR_LOG_HEADLINES)
    proper = {"Debezium", "Debezium's", "AWS", "MSK", "PostgreSQL"}
    for headline in (*_CONNECTOR_LOG_HEADLINES.values(), _UNPARSEABLE_DEFINITION_HEADLINE):
        assert 0 < len(headline) <= 80 and "{" not in headline
        assert not headline.endswith(".")
        # Always composed mid-sentence ("Stopped — <headline>.", "... stopped: <headline>"),
        # so a lower-case fragment unless it opens with a proper noun or acronym.
        assert headline[0].islower() or headline.split()[0] in proper, headline
        (row,) = connector_health_rows({SRC: "FAILED"}, diagnoses={SRC: headline})
        after_dash = row.detail.split(" — ", 1)[1]
        assert after_dash[0].islower() or after_dash.split()[0] in proper, row.detail
    snap = diagnose_connector_log(SRC, _G7_SNAPSHOT_TAIL)
    assert snap is not None and snap.headline == _UNPARSEABLE_DEFINITION_HEADLINE
    stream = diagnose_connector_log(SRC, _G7_STREAMING_TAIL)
    assert stream is not None
    assert stream.headline == "Debezium could not parse a DDL statement in the binary log"


def test_health_path_scoping_ignores_info_lines_and_earlier_task_runs() -> None:
    from dsql_migrator.core.cdc_deployer import _diagnose_connector_log, diagnose_connector_log

    # 1. A PostgreSQL start's INFO line must not label a later, unrelated failure.
    slot_info = (
        "[W] [ts] INFO [c|task-0] Obtained valid replication slot ReplicationSlot [...]\n"
        "[W] [ts] ERROR [c|task-0] WorkerSourceTask{id=c-0} Task threw an uncaught "
        "exception: org.apache.kafka.connect.errors.ConnectException: something else"
    )
    assert diagnose_connector_log(SRC, slot_info, episode_only=True) is None
    # Nor on the Start path, which reads this tail for a PostgreSQL start too: every start
    # that got its slot logs that line. The slot in a line that is not INFO still counts.
    assert _diagnose_connector_log(SRC, slot_info) is None
    start_path = _diagnose_connector_log(SRC, slot_info.replace("[ts] INFO", "[ts] ERROR"))
    assert start_path is not None and "replication slot" in start_path
    # 2. A failure from an EARLIER task run, then a clean restart: not this episode's cause.
    restarted = (
        f"{_G7_STREAMING_TAIL}\n"
        "[W] [ts] INFO [c|task-0] Starting MySqlConnectorTask with configuration:\n"
        "[W] [ts] INFO [c|task-0]    connector.class = io.debezium.connector.mysql.Mysql\n"
        "[W] [ts] WARN [c|task-0] something harmless"
    )
    assert diagnose_connector_log(SRC, restarted, episode_only=True) is None
    # ...and with two runs in the tail it is the LAST start line that bounds the episode.
    start_line = "[W] [ts] INFO [c|task-0] Starting MySqlConnectorTask with configuration:"
    two_runs = "\n".join([
        start_line, _G7_STREAMING_TAIL, start_line, "[W] [ts] WARN [c|task-0] harmless",
    ])
    assert diagnose_connector_log(SRC, two_runs, episode_only=True) is None
    # 3. The failure AFTER the start line is this episode's.
    current = (
        "[W] [ts] INFO [c|task-0] Starting MySqlConnectorTask with configuration:\n"
        f"{_G7_STREAMING_TAIL}"
    )
    found = diagnose_connector_log(SRC, current, episode_only=True)
    assert found is not None and "could not parse a DDL statement" in found.guidance
    # 4. No start line and no level prefixes: exactly the Start path.
    for tail in (_COLUMN_SIZE_LINE, _HISTORY_MISSING_LINE, "Access denied for user 'x'"):
        scoped = diagnose_connector_log(SRC, tail, episode_only=True)
        assert scoped is not None and scoped.guidance == _diagnose_connector_log(SRC, tail)


def test_history_missing_after_failure_rule() -> None:
    from dsql_migrator.core.cdc_deployer import (
        _diagnose_connector_log,
        history_missing_after_failure,
    )

    history = _diagnose_connector_log(SRC, _HISTORY_MISSING_LINE)
    unknown = _diagnose_connector_log(SRC, _UNKNOWN_SCHEMA_LINE)
    snapshot = _diagnose_connector_log(SRC, _G7_SNAPSHOT_TAIL)
    streaming = _diagnose_connector_log(SRC, _G7_STREAMING_TAIL)
    assert history_missing_after_failure("schema_only", history) is True
    assert history_missing_after_failure("schema_only", unknown) is True
    assert history_missing_after_failure("recovery", unknown) is False
    assert history_missing_after_failure("recovery", snapshot) is True
    assert history_missing_after_failure("recovery", streaming) is False
    assert history_missing_after_failure("schema_only", snapshot) is False
    for message in (history, unknown, snapshot, streaming, ""):
        assert history_missing_after_failure(None, message) is False


# ---------------------------------------------------------------------------
# run_cdc_start — G15: re-keyed tables routed by the DEPLOYED sink plugin version
# ---------------------------------------------------------------------------


def _rekey_start_params():
    src = DebeziumSourceConfig(
        name="mysql-source",
        table_include_list=["cdc_demo.orders"],
        message_key_columns={"cdc_demo.orders": ["lead", "id"]},
        sink_keyable={"cdc_demo.orders": ["lead", "id"]},
    )
    sink = SinkConnectorConfig(
        name="mysql-sink", topics=["cdc_demo.orders"], dlq_topic="dsql-sink-dlq"
    )
    return build_cdc_stack_params(src, sink, target_endpoint="ep.on.aws")


def _start_with(params, deployer):
    logs: list[str] = []
    run_cdc_start(
        _FakeHandle(), stack_name=STACK, params=params, deployer=deployer,
        on_log=lambda ts, msg: logs.append(msg), sleep=lambda _s: None,
        connector_timeout_seconds=5.0, poll_interval_seconds=0.0,
    )
    return logs


def test_start_routes_rekeyed_tables_by_the_deployed_plugin_version() -> None:
    # v51+: keyed on the source primary key, the composite key goes to the sink.
    deployer = _FakeDeployer(
        connector_states={SRC: ["CREATING", "RUNNING"], SINK: ["CREATING", "RUNNING"]},
        discovery_params={"PluginVersion": "v51"},
    )
    logs = _start_with(_rekey_start_params(), deployer)
    sent = dict(deployer.updates[0])
    assert sent["MessageKeyColumns"] == ""
    assert sent["SinkKeyColumns"] == r"cdc_demo\.orders:lead,id"
    assert any(
        m.startswith("Re-keyed tables are keyed on their source primary key in the change "
                     "stream") and m.endswith(": cdc_demo.orders.")
        for m in logs
    ), logs

    # An older plugin would ignore the sink key: today's routing, and the log says why.
    old = _FakeDeployer(
        connector_states={SRC: ["CREATING", "RUNNING"], SINK: ["CREATING", "RUNNING"]},
        discovery_params={"PluginVersion": "v50"},
    )
    logs = _start_with(_rekey_start_params(), old)
    sent = dict(old.updates[0])
    assert sent["MessageKeyColumns"] == r"cdc_demo\.orders:lead,id"
    assert sent["SinkKeyColumns"] == ""
    assert any("runs sink plugin v50 and keying them on the source primary key needs v51"
               in m for m in logs), logs
    # ...naming the table first, and what the redeploy it advises costs on this engine.
    assert any(m.startswith("Re-keyed tables (cdc_demo.orders) stay keyed")
               and "On MySQL the delete also deletes the stream position" in m
               for m in logs), logs

    # No PluginVersion read: unknown, so the same safe routing with the 'unknown' wording.
    unknown = _FakeDeployer(
        connector_states={SRC: ["CREATING", "RUNNING"], SINK: ["CREATING", "RUNNING"]},
    )
    logs = _start_with(_rekey_start_params(), unknown)
    assert dict(unknown.updates[0])["MessageKeyColumns"] == r"cdc_demo\.orders:lead,id"
    assert any("the sink plugin version of this CDC infrastructure is unknown" in m
               for m in logs), logs


def test_an_older_running_stack_keeps_its_fast_path() -> None:
    # A stack deployed before SinkKeyColumns existed has no such parameter: its value reads
    # as "", the same as what Start sends for it, so an unchanged RUNNING pipeline is not
    # updated (config_changed stays False).
    deployed = {
        k: v for k, v in _connector_overrides().items() if k != "SinkKeyColumns"
    }
    assert "SinkKeyColumns" not in deployed
    deployer = _FakeDeployer(
        connector_states={SRC: ["RUNNING"], SINK: ["RUNNING"]},
        discovery_params=deployed,
    )
    logs = _run_start(_FakeHandle(), deployer)
    assert deployer.updates == []
    assert any("already RUNNING with the requested configuration" in m for m in logs)


def test_start_refuses_an_oversized_rekey_parameter_before_any_update() -> None:
    src = DebeziumSourceConfig(
        name="mysql-source",
        table_include_list=["cdc_demo.orders"],
        message_key_columns={
            f"cdc_demo.table_with_a_long_name_{i:04d}": ["tenant_identifier", "id"]
            for i in range(120)
        },
    )
    sink = SinkConnectorConfig(
        name="mysql-sink", topics=["cdc_demo.orders"], dlq_topic="dsql-sink-dlq"
    )
    params = build_cdc_stack_params(src, sink, target_endpoint="ep.on.aws")
    assert len(dict(params.filled)["MessageKeyColumns"].encode()) > 4096
    deployer = _FakeDeployer()
    with pytest.raises(CdcDeployError) as exc:
        _start_with(params, deployer)
    assert "(MessageKeyColumns), over CloudFormation's 4,096-byte limit" in str(exc.value)
    assert "No connectors were changed" in str(exc.value)
    assert deployer.updates == []
    assert "submit_update" not in deployer.calls


# ---------------------------------------------------------------------------
# G19: a failed Start names its cause -- the app's own log reader, the unmatched excerpt,
# the empty-log message, the offered GTID set, and the GTID-positioning needles
# ---------------------------------------------------------------------------

# The live Seoul failure (2026-10-07): with the GTID set emptied by the old template's
# gtid.source.excludes ".*", MySQL streamed the retained binary log from its beginning and
# Debezium died on an unparseable DDL BEFORE the start point. The rollback showed only the
# CloudFormation status, because the deployer (CdcDeployRole) cannot read the log group.
_SEOUL_TAIL = (
    "INFO Connected to binlog at db:3306, starting at BinlogOffsetContext{restartGtidSet=\n"
    "ERROR Error during binlog processing. Last offset stored = {ts_sec=1791067989, "
    "file=mysql-bin-changelog.000008, pos=5149734, gtids=1dff02db-0000:1-808, event=1}, "
    "binlog reader near position = mysql-bin-changelog.000008/5149734\n"
    "io.debezium.text.ParsingException: DDL statement couldn't be parsed. Please open a "
    "Jira issue with the statement 'CREATE TABLE `migration_schema`.g7live_kw (id INT "
    "PRIMARY KEY, retain INT)'\n"
    "no viable alternative at input 'retain'"
)


class _AppReader:
    """The app's own log reader (MskConnectController.connector_log_tail stand-in).

    ``calls`` records ``(stack, connector)``; ``since`` records the ``since`` each read
    was limited to (None: unlimited)."""

    def __init__(self, logs=None, *, raises=None):
        self.logs = dict(logs or {})
        self.raises = raises
        self.calls: list = []
        self.since: list = []

    def __call__(self, stack_name, connector_name, *, since=None):
        self.calls.append((stack_name, connector_name))
        self.since.append(since)
        if self.raises is not None:
            raise self.raises
        return self.logs.get(connector_name, "")


def _run_start_with_reader(deployer, reader):
    handle = _FakeHandle()
    captured: list[str] = []
    with pytest.raises(CdcDeployError) as exc:
        run_cdc_start(
            handle, stack_name=STACK, params=_start_params(), deployer=deployer,
            on_log=lambda ts, msg: captured.append(msg), sleep=lambda _s: None,
            connector_timeout_seconds=5.0, poll_interval_seconds=0.0,
            log_tail=reader,
        )
    return str(exc.value), captured


def test_a_rollback_is_diagnosed_through_the_app_reader_when_the_deploy_role_cannot_read():
    deployer = _FakeDeployer(stack_statuses=("UPDATE_ROLLBACK_COMPLETE",))  # deployer tail ""
    reader = _AppReader({SRC: _SEOUL_TAIL})
    msg, _logs = _run_start_with_reader(deployer, reader)
    assert "Stack operation ended in" not in msg
    assert "could not parse a DDL statement in the source's binary log" in msg
    assert (
        'It begins "CREATE TABLE `migration_schema`.g7live_kw (id INT PRIMARY KEY, retain '
        'INT)" (quoted values are hidden).'
    ) in msg
    assert (STACK, SRC) in reader.calls


def test_a_rollback_repeats_the_failed_connectors_masked_last_line():
    deployer = _FakeDeployer(
        stack_statuses=("UPDATE_ROLLBACK_COMPLETE",),
        events=[
            ("DebeziumSourceConnector", "CREATE_FAILED",
             "Resource handler returned message: \"Invalid request\""),
            ("DsqlSinkConnector", "CREATE_FAILED", "Resource creation cancelled"),
        ],
    )
    reader = _AppReader({
        SRC: (
            "INFO starting\n"
            "ERROR org.apache.kafka.connect.errors.ConnectException: odd value "
            "'alice@example.com' rejected, password=hunter2\n"
        ),
        SINK: "INFO [dsql-sink] consumer group joined\n",
    })
    msg, _logs = _run_start_with_reader(deployer, reader)
    assert msg.startswith(f"Stack operation ended in 'UPDATE_ROLLBACK_COMPLETE': {SRC} failed. ")
    assert "(quoted values hidden)" in msg
    assert "ConnectException: odd value '?' rejected, password=***" in msg
    assert "alice@example.com" not in msg and "hunter2" not in msg
    # The cancelled sink did not fail on its own: its benign line is never "the cause".
    assert "consumer group joined" not in msg
    # The failed connector is read first.
    assert reader.calls[0] == (STACK, SRC)


def test_a_rollback_with_no_readable_log_line_says_so():
    deployer = _FakeDeployer(
        stack_statuses=("UPDATE_ROLLBACK_COMPLETE",),
        events=[("DebeziumSourceConnector", "CREATE_FAILED", "Resource handler returned")],
    )
    msg, _logs = _run_start_with_reader(deployer, _AppReader())
    assert msg.startswith("Stack operation ended in 'UPDATE_ROLLBACK_COMPLETE'. ")
    assert f"No worker-log line was found for {SRC} in the CloudWatch log group " in msg
    assert f"/msk-connect/{STACK}-cdc" in msg
    assert "this app cannot read that log group" in msg
    # A reader that raises counts as empty and falls back to the deployer's (also empty).
    msg2, _ = _run_start_with_reader(
        _FakeDeployer(
            stack_statuses=("UPDATE_ROLLBACK_COMPLETE",),
            events=[("DebeziumSourceConnector", "CREATE_FAILED", "")],
        ),
        _AppReader(raises=RuntimeError("AccessDenied")),
    )
    assert "No worker-log line was found for" in msg2


def test_a_rollback_without_the_app_reader_keeps_todays_message():
    handle = _FakeHandle()
    deployer = _FakeDeployer(
        stack_statuses=("UPDATE_ROLLBACK_COMPLETE",),
        events=[("DebeziumSourceConnector", "CREATE_FAILED", "Resource handler returned")],
    )
    with pytest.raises(CdcDeployError) as exc:
        _run_start(handle, deployer)
    assert str(exc.value) == "Stack operation ended in 'UPDATE_ROLLBACK_COMPLETE'."
    # A rollback with no failed connector event and the reader: the unchanged wording.
    msg, _ = _run_start_with_reader(
        _FakeDeployer(stack_statuses=("UPDATE_ROLLBACK_COMPLETE",)), _AppReader()
    )
    assert msg == "Stack operation ended in 'UPDATE_ROLLBACK_COMPLETE'."


def test_the_app_reader_is_read_before_the_deployer_and_falls_back_to_it():
    from dsql_migrator.core.cdc_deployer import _read_connector_log

    deployer = _FakeDeployer(connector_logs={SRC: "deployer view"})
    assert _read_connector_log(deployer, _AppReader({SRC: "app view"}), STACK, SRC) == "app view"
    assert _read_connector_log(deployer, _AppReader(), STACK, SRC) == "deployer view"
    assert _read_connector_log(
        deployer, _AppReader(raises=RuntimeError("x")), STACK, SRC
    ) == "deployer view"
    assert _read_connector_log(deployer, None, STACK, SRC) == "deployer view"


def test_the_connector_waits_read_through_the_app_reader():
    from dsql_migrator.core.cdc_deployer import (
        _StageDriver,
        _connector_timeout_message,
    )

    handle = _FakeHandle()
    driver = _StageDriver(handle, stages=CDC_START_STAGES, on_log=lambda *_a: None,
                          sleep=lambda _s: None)
    deployer = _FakeDeployer(connector_states={SRC: ["FAILED"]})  # deployer tail ""
    reader = _AppReader({SRC: "ERROR Communications link failure"})
    with pytest.raises(CdcDeployError) as exc:
        _wait_connector_running(
            deployer, SRC, "connectors_running", driver, 5.0, 0.0,
            stack_name=STACK, log_tail=reader,
        )
    assert "could not reach the source MySQL" in str(exc.value)
    timed = _connector_timeout_message(
        _FakeDeployer(), STACK, SRC, log_tail=_AppReader({SRC: "ERROR odd thing 'v'"})
    )
    assert timed.startswith(f"{SRC} did not reach RUNNING in time.")
    assert "ERROR odd thing '?'" in timed


def test_the_offer_line_names_the_gtid_set_only_when_the_seed_carries_one():
    from datetime import datetime, timezone

    from dsql_migrator.core.models import Watermark

    def _offer(wm):
        captured: list[str] = []
        run_cdc_start(
            _FakeHandle(), stack_name=STACK, params=_start_params(),
            deployer=_FakeDeployer(
                connector_states={SRC: ["RUNNING"], SINK: ["CREATING", "RUNNING"]}
            ),
            on_log=lambda ts, msg: captured.append(msg), sleep=lambda _s: None,
            watermark=wm, connector_timeout_seconds=5.0, poll_interval_seconds=0.0,
        )
        return next(m for m in captured if "Offering CDC start offset" in m)

    ts = datetime(2026, 6, 27, 12, 0, tzinfo=timezone.utc)
    with_set = _offer(Watermark(binlog_file="F", binlog_position=7, gtid_executed="U:1-5",
                                snapshot_timestamp=ts))
    assert with_set.startswith(
        "Offering CDC start offset F:7 with GTID set U:1-5 (Full Load watermark)"
    )
    without = _offer(Watermark(binlog_file="F", binlog_position=7, snapshot_timestamp=ts))
    assert without == (
        "Offering CDC start offset F:7 (Full Load watermark) to the seeder; not applied if "
        "the committed offset is already at/past it."
    )
    long_set = ",".join(f"{i:08d}-0000-0000-0000-000000000000:1-9" for i in range(10))
    capped = _offer(Watermark(binlog_file="F", binlog_position=7, gtid_executed=long_set,
                              snapshot_timestamp=ts))
    assert " …" in capped and long_set not in capped


def test_the_unmatched_excerpt_masks_quoted_values():
    from dsql_migrator.core.cdc_deployer import _connector_log_excerpt

    assert _connector_log_excerpt(
        "ERROR Duplicate entry 'alice@x' for key 'users.email'"
    ) == "ERROR Duplicate entry '?' for key '?'"
    assert _connector_log_excerpt('ERROR value "secret-ish" refused') == (
        'ERROR value "?" refused'
    )


# The server errors GTID positioning can end in (MySQL 8.0 / 5.7 / anonymous transaction).
_PURGED_80_TAIL = (
    "ERROR Error during binlog processing. Last offset stored = {...}\n"
    "com.github.shyiko.mysql.binlog.network.ServerException: Cannot replicate because the "
    "source purged required binary logs. Replicate the missing transactions from "
    "elsewhere, or provision a new replica from backup."
)
_PURGED_57_TAIL = (
    "ERROR Error during binlog processing. Last offset stored = {...}\n"
    "com.github.shyiko.mysql.binlog.network.ServerException: The replica is connecting "
    "using AUTO_POSITION = 1, but the source has purged binary logs containing GTIDs that "
    "the replica requires."
)
_ANONYMOUS_TAIL = (
    "ERROR Error during binlog processing. Last offset stored = {...}\n"
    "com.github.shyiko.mysql.binlog.network.ServerException: Cannot replicate anonymous "
    "transaction when AUTO_POSITION = 1, at file ./mysql-bin-changelog.000009, position 4."
)


def test_the_gtid_positioning_failures_are_diagnosed():
    from dsql_migrator.core.cdc_deployer import (
        DEFINITION_SNAPSHOT_MARK,
        SCHEMA_HISTORY_MARK,
        diagnose_connector_log,
        history_missing_after_failure,
    )
    from dsql_migrator.ui.cdc_start_point_gate import RELOAD_RESETS_MANUAL

    purged_headline = "the source has purged binary logs CDC's GTID set does not cover"
    anon_headline = "the source wrote changes without a GTID after CDC's start point"
    for tail, headline, phrase in (
        (_PURGED_80_TAIL, purged_headline, "already purged binary logs"),
        (_PURGED_57_TAIL, purged_headline, "already purged binary logs"),
        (_ANONYMOUS_TAIL, anon_headline, "changes written without a GTID"),
    ):
        for episode_only in (False, True):
            found = diagnose_connector_log(SRC, tail, episode_only=episode_only)
            assert found is not None and found.headline == headline, tail
        guidance = found.guidance
        assert guidance.startswith(f"{SRC} failed: the source runs gtid_mode=ON")
        assert phrase in guidance
        assert guidance.index("Stop CDC") < guidance.index("Start CDC")
        assert "Start CDC again" not in guidance
        assert SCHEMA_HISTORY_MARK not in guidance
        assert DEFINITION_SNAPSHOT_MARK not in guidance
        assert RELOAD_RESETS_MANUAL in guidance
        for mode in ("schema_only", "recovery"):
            assert history_missing_after_failure(mode, guidance) is False
    assert "ON_PERMISSIVE" in diagnose_connector_log(SRC, _ANONYMOUS_TAIL).guidance
    assert "binlog retention hours" in diagnose_connector_log(SRC, _PURGED_80_TAIL).guidance
    # Debezium's own WARN that an offset is no longer available is not a server refusal.
    assert diagnose_connector_log(
        SRC, "WARN Last recorded offset is no longer available on the server."
    ) is None


def test_the_gtid_needles_sit_below_the_ddl_entry_and_above_the_link_needles():
    from dsql_migrator.core.cdc_deployer import (
        _CONNECTOR_LOG_DIAGNOSES,
        _UNPARSEABLE_DDL_NEEDLE,
    )

    needles = [n for n, _g in _CONNECTOR_LOG_DIAGNOSES]
    ddl = needles.index(_UNPARSEABLE_DDL_NEEDLE)
    for needle in (
        "cannot replicate anonymous transaction",
        "purged required binary logs",
        "has purged binary logs containing gtids",
    ):
        assert ddl < needles.index(needle) < needles.index("communications link failure")
    assert needles[-1] == "failed testing connection"


# ---------------------------------------------------------------------------
# G19 review: the purged-GTID guidance splits its two causes
# ---------------------------------------------------------------------------


def test_the_purged_guidance_offers_the_gapless_resume_for_an_earlier_versions_manual_start():
    # A pipeline 0.1.565 or earlier started from a Manual point recorded a GTID set without
    # the purged range: the source still holds every change since CDC stopped, and
    # ON_PERMISSIVE resumes by file:position with no gap. Only the retention cause loses
    # the changes.
    from dsql_migrator.core.cdc_deployer import diagnose_connector_log

    for tail in (_PURGED_80_TAIL, _PURGED_57_TAIL):
        guidance = diagnose_connector_log(SRC, tail).guidance
        assert (
            "If the binlog retention ran out while CDC was stopped or behind, those changes "
            "can no longer be streamed."
        ) in guidance
        assert guidance.count("can no longer be streamed") == 1  # tied to retention only
        assert (
            "If an earlier version of the tool started this pipeline from a Manual start "
            "point (CDC only included), the source may still hold every change since CDC "
            "stopped"
        ) in guidance
        assert (
            "set the source's gtid_mode to ON_PERMISSIVE until cut over (a parameter-group "
            "change on RDS and Aurora), then Start CDC: Debezium resumes from where it "
            "stopped by binlog file:position, with no gap"
        ) in guidance
        assert "back to ON_PERMISSIVE" not in guidance  # the source was ON all along
        assert "While gtid_mode stays ON, Retry CDC fails the same way" in guidance
        # The ON_PERMISSIVE way comes before the new start points, which lose changes.
        assert guidance.index("ON_PERMISSIVE") < guidance.index("Re-run Full Load")


# ---------------------------------------------------------------------------
# G19 review: the rollback diagnosis is limited to this Start and its failed resources
# ---------------------------------------------------------------------------

from datetime import datetime as _dt, timedelta as _td, timezone as _tz  # noqa: E402

_T0 = _dt(2026, 10, 7, 12, 0, tzinfo=_tz.utc)
_MS = lambda t: int(t.timestamp() * 1000)  # noqa: E731


class _TimedLogs:
    """CloudWatch Logs double: streams in DescribeLogStreams order, events with timestamps;
    GetLogEvents honours startTime as the service does (events at or after it)."""

    def __init__(self, streams):
        self.streams = streams  # [(name, [(datetime, message), ...]), ...]
        self.calls: list = []

    def describe_log_streams(self, **kw):
        self.calls.append(("describe_log_streams", kw))
        return {"logStreams": [{"logStreamName": n} for n, _e in self.streams][:10]}

    def get_log_events(self, **kw):
        self.calls.append(("get_log_events", kw))
        events = dict(self.streams).get(kw["logStreamName"], [])
        start = kw.get("startTime")
        return {"events": [
            {"timestamp": _MS(t), "message": m} for t, m in events
            if start is None or _MS(t) >= start
        ]}


def _real_reader(logs):
    """The reader MySQL Start CDC passes: MskConnectController.connector_log_tail."""
    from dsql_migrator.core.msk_connect_controller import MskConnectController

    class _Session:
        def client(self, _service, **_k):
            return logs

    return MskConnectController("us-east-1", session=_Session()).connector_log_tail


_YESTERDAY = _T0 - _td(days=1)
_STALE_SRC = (f"{SRC}/worker-0", [(_YESTERDAY, line) for line in _SEOUL_TAIL.splitlines()])


def _rollback_now(monkeypatch, events, streams):
    import dsql_migrator.core.cdc_deployer as _dep

    monkeypatch.setattr(_dep, "_now", lambda: _T0)  # this Start's submit time
    deployer = _FakeDeployer(stack_statuses=("UPDATE_ROLLBACK_COMPLETE",), events=events)
    logs = _TimedLogs(streams)
    msg, _captured = _run_start_with_reader(deployer, _real_reader(logs))
    return msg, logs


def test_a_seeder_failure_is_named_and_never_diagnosed_from_an_earlier_starts_log(monkeypatch):
    msg, logs = _rollback_now(
        monkeypatch,
        [("CdcStartPrepResource", "CREATE_FAILED",
          "Received response status [FAILED] from custom resource. Message returned: "
          "KafkaTimeoutError: brokers not ready, password=hunter2")],
        [_STALE_SRC],
    )
    assert msg == (
        "Stack operation ended in 'UPDATE_ROLLBACK_COMPLETE': CdcStartPrepResource failed — "
        "Received response status [FAILED] from custom resource. Message returned: "
        "KafkaTimeoutError: brokers not ready, password=***. No connector reported a "
        "failure, so no connector worker log is shown."
    )
    assert not [c for c in logs.calls if c[0] == "get_log_events"]  # no connector read
    # A reason ending in a period reads as one sentence.
    msg2, _ = _rollback_now(
        monkeypatch,
        [("CdcStartPrepResource", "CREATE_FAILED", "Seeder timed out after 60.0 secs.")],
        [_STALE_SRC],
    )
    assert msg2.endswith(
        "CdcStartPrepResource failed — Seeder timed out after 60.0 secs. No connector "
        "reported a failure, so no connector worker log is shown."
    )


def test_a_connector_rejected_before_it_logged_is_not_given_an_earlier_starts_cause(
    monkeypatch,
):
    msg, logs = _rollback_now(
        monkeypatch,
        [("DebeziumSourceConnector", "CREATE_FAILED",
          'Resource handler returned message: "Invalid request"')],
        [_STALE_SRC],
    )
    assert "could not parse a DDL statement" not in msg and "g7live_kw" not in msg
    assert msg.startswith(
        f"Stack operation ended in 'UPDATE_ROLLBACK_COMPLETE'. No worker-log line was found "
        f"for {SRC} in the CloudWatch log group /msk-connect/{STACK}-cdc since this Start"
    )
    gets = [kw for c, kw in logs.calls if c == "get_log_events"]
    assert gets and all(kw["startTime"] == _MS(_T0) - 120_000 for kw in gets)


def test_a_failed_sinks_own_line_outranks_a_stale_source_signature(monkeypatch):
    fresh_sink = (f"{SINK}/worker-0", [(_T0 + _td(minutes=3),
                                        "ERROR something nobody wrote a needle for 'v'")])
    msg, _logs = _rollback_now(
        monkeypatch,
        [("DsqlSinkConnector", "CREATE_FAILED", "Resource handler returned message"),
         ("DebeziumSourceConnector", "CREATE_FAILED", "Resource creation cancelled")],
        [_STALE_SRC, fresh_sink],
    )
    assert msg.startswith(f"Stack operation ended in 'UPDATE_ROLLBACK_COMPLETE': {SINK} failed. ")
    assert "ERROR something nobody wrote a needle for '?'" in msg
    assert "g7live_kw" not in msg and "could not parse a DDL statement" not in msg


def test_this_starts_own_failure_is_still_diagnosed(monkeypatch):
    # The Seoul failure itself, written after this Start's submit: the G7 diagnosis.
    fresh = (f"{SRC}/worker-1", [(_T0 + _td(minutes=14), line) for line in _SEOUL_TAIL.splitlines()])
    msg, _logs = _rollback_now(
        monkeypatch,
        [("DebeziumSourceConnector", "CREATE_FAILED", "Resource handler returned message")],
        [_STALE_SRC, fresh],  # the stale stream is described FIRST (eventually consistent)
    )
    assert "could not parse a DDL statement in the source's binary log" in msg


def test_the_log_reader_limits_by_time_only_when_asked():
    from dsql_migrator.core.cdc_stack_deployer import read_connector_log_tail

    logs = _TimedLogs([_STALE_SRC])
    assert read_connector_log_tail(logs, STACK, SRC) == _SEOUL_TAIL  # unchanged without since
    assert "startTime" not in logs.calls[-1][1]
    logs = _TimedLogs([_STALE_SRC])
    assert read_connector_log_tail(logs, STACK, SRC, since=_T0) == ""
    assert logs.calls[-1][1]["startTime"] == _MS(_T0) - 120_000


def test_rollback_never_blames_the_cancelled_sink_with_its_benign_line():
    # Real stack events carry IN_PROGRESS lines too; only a resource that failed on its
    # own counts -- not one CloudFormation cancelled, and not a status that is not *_FAILED.
    deployer = _FakeDeployer(
        stack_statuses=("UPDATE_ROLLBACK_COMPLETE",),
        events=[
            ("DebeziumSourceConnector", "CREATE_IN_PROGRESS", ""),
            ("DsqlSinkConnector", "CREATE_IN_PROGRESS", ""),
            ("DebeziumSourceConnector", "CREATE_IN_PROGRESS", "Resource creation Initiated"),
            ("DsqlSinkConnector", "CREATE_IN_PROGRESS", "Resource creation Initiated"),
            ("DebeziumSourceConnector", "CREATE_FAILED",
             'Resource handler returned message: "Invalid request"'),
            ("DsqlSinkConnector", "CREATE_FAILED", "Resource creation cancelled"),
        ],
    )
    reader = _AppReader({SINK: "INFO [dsql-sink] consumer group joined\n"})
    msg, _logs = _run_start_with_reader(deployer, reader)
    assert msg.startswith(
        "Stack operation ended in 'UPDATE_ROLLBACK_COMPLETE'. No worker-log line was found "
        f"for {SRC} in the CloudWatch log group "
    )
    assert SINK not in msg and "consumer group joined" not in msg
    assert reader.calls == [(STACK, SRC)]  # only the connector that failed is read
    assert reader.since and all(s is not None for s in reader.since)  # limited to this Start


def test_rollback_diagnoses_the_failed_connector_not_a_cancelled_one():
    deployer = _FakeDeployer(
        stack_statuses=("UPDATE_ROLLBACK_COMPLETE",),
        events=[
            ("DsqlSinkConnector", "CREATE_FAILED",
             'Resource handler returned message: "Invalid request"'),
            ("DebeziumSourceConnector", "CREATE_FAILED", "Resource creation cancelled"),
        ],
    )
    reader = _AppReader({
        SRC: "ERROR Communications link failure\n",
        SINK: "ERROR java.lang.NoSuchFieldError: AUTH_SCHEME_PROVIDER\n",
    })
    msg, _logs = _run_start_with_reader(deployer, reader)
    assert reader.calls[0] == (STACK, SINK)
    assert msg.startswith(f"{SINK} failed with an AWS SDK conflict")
    assert "could not reach the source MySQL" not in msg
    # Both failed on their own: read in the order the stack events reported them, so the
    # connector that failed FIRST names the cause.
    both = _FakeDeployer(
        stack_statuses=("UPDATE_ROLLBACK_COMPLETE",),
        events=[
            ("DsqlSinkConnector", "CREATE_FAILED", "Resource handler returned message"),
            ("DebeziumSourceConnector", "CREATE_FAILED", "Resource handler returned message"),
        ],
    )
    reader2 = _AppReader({
        SRC: "ERROR Communications link failure\n",
        SINK: "ERROR java.lang.NoSuchFieldError: AUTH_SCHEME_PROVIDER\n",
    })
    msg2, _ = _run_start_with_reader(both, reader2)
    assert reader2.calls[0] == (STACK, SINK)
    assert msg2.startswith(f"{SINK} failed with an AWS SDK conflict")


# ---------------------------------------------------------------------------
# G19 review: the excerpt names the error, not the shutdown line after it
# ---------------------------------------------------------------------------

_TASK_DIED_TAIL = (
    "[Worker-0a1] INFO Starting MySqlConnectorTask with configuration:\n"
    "[Worker-0a1] ERROR [src|task-0] WorkerSourceTask{id=src-0} Task threw an uncaught and "
    "unrecoverable exception. Task is being killed and will not recover until manually "
    "restarted (org.apache.kafka.connect.runtime.WorkerTask:212)\n"
    "[Worker-0a1] org.apache.kafka.connect.errors.ConnectException: An exception occurred "
    "in the change event producer. This connector will be stopped.\n"
    "[Worker-0a1] \tat io.debezium.pipeline.ErrorHandler.setProducerThrowable(ErrorHandler.java:67)\n"
    "[Worker-0a1] Caused by: io.debezium.DebeziumException: the binlog file "
    "'mysql-bin.000003' is no longer available on the server\n"
    "[Worker-0a1] \tat io.debezium.connector.binlog.BinlogStreamingChangeEventSource.x(B.java:1)\n"
    "[Worker-0a1] \t... 9 more\n"
    "[Worker-0a1] INFO [src|task-0] Stopping down connector (io.debezium.connector.common.BaseSourceTask:420)\n"
    "[Worker-0a1] INFO [Producer clientId=connector-producer-src-0] Closing the Kafka producer\n"
    "[Worker-0a1] INFO App info kafka.producer for connector-producer-src-0 unregistered\n"
    "[Worker-0a1] INFO Kafka Connect stopped\n"
)


def test_the_excerpt_repeats_the_root_cause_not_the_shutdown_lines():
    from dsql_migrator.core.cdc_deployer import (
        _connector_failure_message,
        _connector_log_excerpt,
    )

    excerpt = _connector_log_excerpt(_TASK_DIED_TAIL)
    assert excerpt == (
        "[Worker-0a1] Caused by: io.debezium.DebeziumException: the binlog file '?' is no "
        "longer available on the server"
    )
    # Through the rollback message and the FAILED-state path alike.
    deployer = _FakeDeployer(
        stack_statuses=("UPDATE_ROLLBACK_COMPLETE",),
        events=[("DebeziumSourceConnector", "CREATE_FAILED", "Resource handler returned")],
    )
    msg, _ = _run_start_with_reader(deployer, _AppReader({SRC: _TASK_DIED_TAIL}))
    failed = _connector_failure_message(
        _FakeDeployer(connector_logs={SRC: _TASK_DIED_TAIL}), STACK, SRC
    )
    for text in (msg, failed):
        assert "is no longer available on the server" in text
        assert "its last error line is repeated" in text
        for absent in ("unregistered", "Kafka Connect stopped", "Stopping down connector"):
            assert absent not in text
    # No INFO lines: never a stack frame either.
    no_info = "\n".join(
        ln for ln in _TASK_DIED_TAIL.splitlines() if " INFO " not in ln
    )
    assert "... 9 more" not in _connector_log_excerpt(no_info)
    # One exception and no cause: its message, not the generic ERROR line before it.
    single = (
        "[Worker-0a1] ERROR Task threw an uncaught and unrecoverable exception\n"
        "[Worker-0a1] org.apache.kafka.connect.errors.ConnectException: nobody wrote a "
        "needle for this\n[Worker-0a1] \tat x.Y.z(Y.java:1)\n[Worker-0a1] INFO stopped\n"
    )
    assert _connector_log_excerpt(single).endswith("ConnectException: nobody wrote a needle for this")


@pytest.mark.parametrize(
    "line, hidden",
    [
        ("ERROR couldn't insert value 'secret-1' into col", "secret-1"),
        ("ERROR the connector's write of 'secret-1' failed", "secret-1"),
        ("ERROR couldn't connect: password='hunter2' rejected", "hunter2"),
        ("ERROR the user's token='abc123' expired", "abc123"),
        ("ERROR users' password='hunter2' rejected", "hunter2"),
        ("ERROR Duplicate entry 'O'Brien-5' for key 'users.name_idx'", "Brien"),
        ("WARN statement DEFAULT N'secret' skipped", "secret"),
        ("WARN statement DEFAULT x'beef' skipped", "beef"),
        ("WARN statement DEFAULT _binary'secret' skipped", "secret"),
        ("WARN statement DEFAULT b'secret' skipped", "secret"),
    ],
)
def test_the_excerpt_masks_values_after_a_contraction_or_a_possessive(line, hidden):
    # An apostrophe inside a word is prose: it must not pair with the value's opening quote
    # (which showed the value in clear) nor hide a password= keyword from the scrub.
    from dsql_migrator.core.cdc_deployer import _connector_log_excerpt

    assert hidden not in _connector_log_excerpt(line)


def test_the_excerpt_keeps_prose_readable():
    from dsql_migrator.core.cdc_deployer import _connector_log_excerpt, _ddl_statement_head

    assert _connector_log_excerpt(
        "WARN Coordinator didn't stop in the expected time, shutting down executor now"
    ) == "WARN Coordinator didn't stop in the expected time, shutting down executor now"
    assert _connector_log_excerpt(
        "ERROR couldn't insert value 'secret-1' into col"
    ) == "ERROR couldn't insert value '?' into col"
    # A DDL statement head keeps the strict SQL scan.
    head = _ddl_statement_head(
        "ERROR ... with the statement 'ALTER TABLE t ADD c varchar(9) DEFAULT N'x''"
    )
    assert head == "ALTER TABLE t ADD c varchar(9) DEFAULT N'?'"


# ---------------------------------------------------------------------------
# G19 review: run_cdc_start's RUNNING-waits read through the app's own reader
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("failing", [SRC, SINK])
def test_run_cdc_start_reads_a_connector_failed_after_the_stack_settled_through_the_app_reader(
    failing,
):
    # The stack update completed, then a connector went FAILED: on Fargate/EC2 the
    # deployer (CdcDeployRole) reads "", so the cause must come through the app's reader.
    deployer = _FakeDeployer(
        stack_statuses=("UPDATE_COMPLETE",),
        connector_states={SRC: ["FAILED"] if failing == SRC else ["RUNNING"],
                          SINK: ["FAILED"] if failing == SINK else ["RUNNING"]},
    )
    reader = _AppReader({
        SRC: "ERROR Communications link failure",
        SINK: "ERROR something odd 'v'",
    })
    msg, _ = _run_start_with_reader(deployer, reader)
    assert (STACK, failing) in reader.calls
    if failing == SRC:
        assert "could not reach the source MySQL" in msg
    else:
        assert msg.startswith(f"{SINK} entered FAILED state. ")
        assert "something odd '?'" in msg


class _RaisingStateDeployer(_FakeDeployer):
    def connector_state(self, connector_name):
        raise RuntimeError("ThrottlingException: Rate exceeded")


@pytest.mark.parametrize("which", ["state", "read-failure"])
def test_the_running_wait_timeouts_read_through_the_app_reader(which):
    from dsql_migrator.core.cdc_deployer import _StageDriver

    deployer = (
        _FakeDeployer(connector_states={SRC: ["CREATING"]})
        if which == "state"
        else _RaisingStateDeployer()
    )
    driver = _StageDriver(_FakeHandle(), stages=CDC_START_STAGES, on_log=lambda *_a: None,
                          sleep=lambda _s: None)
    with pytest.raises(CdcDeployError) as exc:
        _wait_connector_running(
            deployer, SRC, "connectors_running", driver, 0.0, 0.0, stack_name=STACK,
            log_tail=_AppReader({SRC: "ERROR Communications link failure"}),
        )
    msg = str(exc.value)
    assert msg.startswith(f"{SRC} did not reach RUNNING in time.")
    assert "could not reach the source MySQL" in msg
