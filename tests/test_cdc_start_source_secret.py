# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Start CDC when the source login changed after Deploy, and on a stack it cannot prepare.

The source connector logs in with the Secrets Manager secret that Deploy wrote. Nothing wrote
it again, so after a password change the connection test and every check passed on the new
login, the connector failed on the old one, and "verify the credentials, then Start CDC" led
back to the same failure. Start CDC now saves the session's login in the tool's own secret.

A stack created by the EC2 host leaves the CDC topics and the start position to the app that
starts it; a Fargate or local app leaves them to a Lambda that stack does not have.
Doubles only: no AWS, no source, no Aurora DSQL.
"""

from __future__ import annotations

import json
from types import SimpleNamespace

import pytest

from dsql_migrator.config import SecretValue
from dsql_migrator.core import cdc_deployer, secrets
from dsql_migrator.core.activity_log import ActivityStatus
from dsql_migrator.core.cdc import unseeded_start_refusal
from dsql_migrator.core.cdc_deployer import CdcDeployError, run_cdc_start
from dsql_migrator.ui.data_migration import DataMigrationState, _cdc_status, _cdc_ui
from dsql_migrator.ui.data_migration._cdc_source_check import cdc_stack_source

from _fake_rds import FakeRds
from tests import test_cdc_deploy_stages as stages
from tests import test_ui_data_migration as udm

STACK = DataMigrationState().cdc_stack_name
TOOL_SECRET = secrets.cdc_source_secret_name(STACK)
PASSWORD = "n3w-Pa55word"
RDS_HOST = "orders.abc123.us-east-1.rds.amazonaws.com"


def _aws_error(code: str, message: str = "refused") -> Exception:
    return RuntimeError(f"An error occurred ({code}) when calling PutSecretValue: {message}")


class _Secrets:
    """Secrets Manager with one secret; ``errors`` are raised by the first puts, in order."""

    def __init__(self, *errors: Exception) -> None:
        self.errors, self.puts, self.restored = list(errors), [], []

    def put_secret_value(self, *, SecretId: str, SecretString: str) -> dict:  # noqa: N803
        if self.errors:
            raise self.errors.pop(0)
        self.puts.append((SecretId, json.loads(SecretString)))
        return {}

    def restore_secret(self, *, SecretId: str) -> dict:  # noqa: N803
        self.restored.append(SecretId)
        return {}


def _use(monkeypatch, client: _Secrets) -> _Secrets:
    rds = FakeRds(instances=[RDS_HOST]).session()
    monkeypatch.setattr(
        secrets, "build_session",
        lambda *_a, **_k: SimpleNamespace(
            client=lambda service, **k: rds.client(service, **k) if service == "rds" else client))
    return client


def _start(monkeypatch, client, *, deployed=TOOL_SECRET, password=PASSWORD, verified=True,
           secret_id=None, params=None, host="db.example"):
    """The real Start CDC worker; ``deployed`` is the stack's SourceSecretName, ``host`` the
    source of the session and of the stack."""
    _use(monkeypatch, client)
    real = _cdc_ui._start_cdc_deploy

    def _logged_in(ui, state, jobs, refresh, *, inventory=None, session=None):
        session.source_config.username = "cdc_new"
        session.source_config.host, session.source_config.port = host, 3306
        session.source_verified = verified
        session.source_secret_id = secret_id
        result = real(ui, state, jobs, refresh, inventory=inventory, session=session)
        # The session moves on while the job runs: it must not change what the job writes.
        session.source_config = SimpleNamespace(source_type=None, username="other")
        session.source_password = SecretValue("other")
        return result

    monkeypatch.setattr(_cdc_ui, "_start_cdc_deploy", _logged_in)
    udm._g5_patch_source(monkeypatch, live={"app.orders": udm._g5_live(udm._G5_OLD)})
    run = udm._g5_run(
        monkeypatch, source_password=SecretValue(password) if password else None,
        describe_params={
            "DeploySink": "false", "MskBootstrapServers": "", "EngineType": "mysql",
            "SourceDbHostname": host, "SourceDbPort": "3306",
            "SourceSecretName": deployed, **(params or {}),
        },
    )
    run["notes"] = [k for action, k in run["events"] if action == "CDC source secret"]
    shown = repr([run["events"], run["state"].get_cdc_deploy_log(), run["error"]])
    assert PASSWORD not in shown and "cdc_new" not in shown
    return run


@pytest.mark.parametrize("status, host, refused", [
    ("CREATE_COMPLETE", "evil.example", True),
    ("DELETE_IN_PROGRESS", "db.example", False),  # run_cdc_start refuses it
    ("ROLLBACK_COMPLETE", "db.example", False),
    ("UPDATE_ROLLBACK_FAILED", "db.example", None),  # run_cdc_start repairs it
])
def test_start_saves_no_login_for_a_stack_that_changed_during_its_checks(
    monkeypatch, status, host, refused
):
    """Another session deletes the stack and deploys its name for another host while this
    Start prepares the target."""
    client, changed = _Secrets(), []
    monkeypatch.setattr(
        _cdc_ui, "_apply_start_cdc_overlay", lambda *_a, **_k: changed.append(True))
    real = _cdc_ui.cdc_stack_source
    monkeypatch.setattr(
        _cdc_ui, "cdc_stack_source",
        lambda params: real({**(params or {}), "SourceDbHostname": host} if changed else params))
    for judge in ("is_stable_stack_status", "stack_update_needs_undo"):
        was = getattr(_cdc_ui, judge)
        monkeypatch.setattr(_cdc_ui, judge, lambda _status, was=was: was(status))
    run = _start(monkeypatch, client)
    assert changed
    if refused is None:
        assert [name for name, _login in client.puts] == [TOOL_SECRET]
        return
    assert client.puts == [] and run["notes"] == []
    assert (run["error"] is not None and not run["kwargs"]) is refused


def _deploy_log(run) -> str:
    return " ".join(text for _at, text in run["state"].get_cdc_deploy_log())


# --- the source secret ------------------------------------------------------------------------


def test_start_saves_the_login_of_the_session_in_the_secret_the_connector_reads(monkeypatch):
    client = _Secrets()
    run = _start(monkeypatch, client)
    assert run["error"] is None and run["kwargs"]
    assert client.puts == [(TOOL_SECRET, {"username": "cdc_new", "password": PASSWORD})]
    (note,) = run["notes"]
    assert note["status"] is ActivityStatus.INFO
    assert TOOL_SECRET in note["detail"] and note["detail"] in _deploy_log(run)


@pytest.mark.parametrize("change", [
    {"password": None},                      # restored after a restart: the stored one stays
    # Not the tool's own secret: never written.
    {"deployed": "team/orders/source", "host": RDS_HOST},
    {"deployed": ""},                        # the stack does not say
    {"secret_id": TOOL_SECRET},              # connected with that very secret
])
def test_start_writes_no_secret_otherwise_and_still_runs(monkeypatch, change):
    client = _Secrets()
    run = _start(monkeypatch, client, **change)
    assert run["error"] is None and run["kwargs"]
    assert client.puts == [] and run["notes"] == []


def test_start_does_not_save_a_login_that_did_not_pass_its_test(monkeypatch):
    client = _Secrets()
    run = _start(monkeypatch, client, verified=False)
    assert run["error"] is None and run["kwargs"] and client.puts == []
    (note,) = run["notes"]
    assert note["status"] is ActivityStatus.WARNING
    assert "test the source connection on the Connect step" in note["detail"]


def test_a_secret_that_cannot_be_updated_does_not_stop_the_start_but_says_what_to_do(monkeypatch):
    run = _start(monkeypatch, _Secrets(_aws_error("AccessDeniedException")))
    assert run["error"] is None and run["kwargs"]
    (note,) = run["notes"]
    assert note["status"] is ActivityStatus.WARNING
    assert f"Could not update the existing source secret '{TOOL_SECRET}'" in note["detail"]
    assert "correct the secret in AWS Secrets Manager" in note["detail"]
    assert note["detail"] in _deploy_log(run)


def test_a_secret_that_is_gone_is_not_created_again(monkeypatch):
    # The connector's role may read only the ARN the stack was deployed with.
    client = _Secrets(_aws_error("ResourceNotFoundException"))
    run = _start(monkeypatch, client)
    assert run["kwargs"] and client.puts == []
    (note,) = run["notes"]
    assert note["status"] is ActivityStatus.WARNING
    assert "does not exist any more" in note["detail"]


def test_a_session_on_another_secret_is_told_which_one_the_connector_reads(monkeypatch):
    client = _Secrets()
    arn = "arn:aws:secretsmanager:us-east-1:111122223333:secret:team/orders-AbCdEf"
    run = _start(monkeypatch, client, secret_id=arn)
    assert run["kwargs"] and client.puts == []
    (note,) = run["notes"]
    assert note["status"] is ActivityStatus.WARNING
    assert f"'{TOOL_SECRET}'" in note["detail"] and "'team/orders'" in note["detail"]


def test_a_secret_scheduled_for_deletion_is_restored_before_it_is_updated(monkeypatch):
    client = _use(monkeypatch, _Secrets(_aws_error(
        "InvalidRequestException",
        "You can't perform this operation on the secret because it was marked for deletion.")))
    assert secrets.update_source_secret(
        stack_name=STACK, username="u", password=PASSWORD, aws_profile=None, region="r")
    assert client.restored == [TOOL_SECRET] and len(client.puts) == 1


# --- the failure names the secret -------------------------------------------------------------


@pytest.mark.parametrize(("log", "cause"), [
    ("Access denied for user 'cdc'@'10.0.0.1'", "the source MySQL rejected"),
    ('Failed testing connection for jdbc:postgresql://h/app with user \'cdc\'\n'
     'org.postgresql.util.PSQLException: FATAL: password authentication failed for user "cdc"',
     "the source PostgreSQL rejected"),
])
def test_a_refused_login_names_the_secret_the_connector_reads(log, cause):
    deployer = stages._FakeDeployer(
        stack_statuses=("UPDATE_ROLLBACK_COMPLETE",),
        discovery_params={"SourceSecretName": "team/orders"})
    lines, on_log = stages._logs()
    with pytest.raises(CdcDeployError) as raised:
        run_cdc_start(
            stages._FakeHandle(), stack_name=STACK, params=stages._start_params(),
            deployer=deployer, on_log=on_log, sleep=lambda _s: None,
            log_tail=lambda *_a, **_k: log)
    message = str(raised.value)
    assert cause in message and "deployed with ('team/orders')" in message
    assert any("('team/orders')" in str(line) for line in lines)


def test_a_connector_that_stops_later_names_the_secret_too():
    state = DataMigrationState()
    state.set_cdc_deployed_source(cdc_stack_source(
        {"SourceDbHostname": "h", "SourceSecretName": "team/orders"}))
    name = f"{STACK}-debezium-source"
    controller = SimpleNamespace(
        connector_log_tail=lambda *_a: "ERROR Access denied for user 'cdc'@'10.0.0.1'")
    status = SimpleNamespace(name=name, state=_cdc_status.ConnectorState.FAILED)
    _cdc_status._read_connector_diagnoses(state, controller, [status], {})
    assert "('team/orders')" in state.cdc_connector_diagnoses[name].guidance


def test_a_postgres_start_line_about_its_slot_is_not_taken_for_a_slot_failure():
    log = ("[Worker-1] [2026-12-28 10:00:00,000] INFO [c|task-0] Obtained valid replication "
           "slot ReplicationSlot [active=false]\n"
           "[Worker-1] [2026-12-28 10:00:01,000] ERROR [c|task-0] permission denied for table t")
    assert cdc_deployer._diagnose_connector_log("src", log) is None
    failed = log.replace("permission denied for table t", "Creation of replication slot failed")
    assert "replication slot" in cdc_deployer._diagnose_connector_log("src", failed)


def test_the_sink_of_a_stack_without_a_seeder_is_a_connector_in_the_stack_events():
    # The logical ID every PostgreSQL stack has: its failure read "No connector reported a
    # failure", and its log was not shown.
    event = "DsqlSinkConnectorExternal CREATE_FAILED — error"
    assert cdc_deployer._failed_connector_in_event(event, ["src", "sink"]) == "sink"


# --- a stack only its own host can prepare ----------------------------------------------------

EXTERNAL = {"SeedMode": "External", "EngineType": "mysql", "DeploySink": "false",
            "MskBootstrapServers": ""}


@pytest.mark.parametrize(("seed_mode", "change", "refused"), [
    ("lambda", {}, True),
    ("external", {}, False),                       # the EC2 host itself
    ("lambda", {"SeedMode": "Lambda"}, False),
    ("lambda", {"SeedMode": None}, False),         # deployed before the parameter existed
    ("lambda", {"EngineType": "postgres"}, False),
    ("lambda", {"DeploySink": "true"}, False),     # started, then stopped: it has a position
    ("lambda", {"MskBootstrapServers": "b"}, False),  # its connectors exist
])
def test_only_a_first_start_that_nobody_would_prepare_is_refused(seed_mode, change, refused):
    text = unseeded_start_refusal(seed_mode, STACK, {**EXTERNAL, **change})
    assert bool(text) is refused
    assert text is None or ("Start CDC from the EC2 host" in text
                            and "Delete CDC infrastructure" in text)


def test_the_start_job_refuses_it_before_it_changes_anything(monkeypatch):
    client = _Secrets()
    overlay = []
    monkeypatch.setattr(_cdc_ui, "_apply_start_cdc_overlay", lambda *_a, **_k: overlay.append(1))
    run = _start(monkeypatch, client, params=EXTERNAL)
    assert run["kwargs"] == {} and overlay == [] and client.puts == []
    assert str(run["error"]).startswith(
        "Start CDC blocked: This deployment of the tool cannot start this CDC stack.")
    assert "Start CDC from the EC2 host" in str(run["error"])


def test_the_deployer_refuses_it_for_a_caller_without_the_page():
    deployer = stages._FakeDeployer(discovery_params=dict(EXTERNAL))
    _lines, on_log = stages._logs()
    with pytest.raises(CdcDeployError, match="EC2 host"):
        run_cdc_start(
            stages._FakeHandle(), stack_name=STACK, params=stages._start_params(),
            deployer=deployer, on_log=on_log, sleep=lambda _s: None)
    assert deployer.calls == ["discover_stack"]
