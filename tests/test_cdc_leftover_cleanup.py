# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""What a CDC delete still has to clean up when the cdc-stack is not simply deleted.

The stack can go away outside the app (deleted in the CloudFormation console after a
DELETE_FAILED), never have existed (Start over after a PostgreSQL Full Load, before Deploy
CDC infrastructure), or refuse to delete a resource. In each case the replication slot, the
source-credentials secret or the resource stays, and the app says so or cleans it up.
"""

from __future__ import annotations

from datetime import datetime, timezone

import pytest

import dsql_migrator.core.secrets as secrets
from dsql_migrator.core import cdc_pg_slot
from dsql_migrator.core.cdc_deployer import (
    CdcDeployError,
    CdcStackDiscovery,
    run_cdc_delete,
)

STACK = "dsql-cdc-stack"
SLOT = cdc_pg_slot.pg_slot_name(STACK)
PUB = cdc_pg_slot.pg_publication_name(STACK)
LSN = "0/16B3748"
SUBMITTED = datetime(2026, 12, 1, 9, 0, tzinfo=timezone.utc)
PG_PARAMS = {
    "EngineType": "postgres",
    "SourceDbHostname": "pg.example.com",
    "SourceDbPort": "5432",
    "PgDatabaseName": "app",
    "PgSlotName": SLOT,
    "PgPublicationName": PUB,
}


class _Job:
    def __init__(self) -> None:
        self.chunks: list = []
        self.error_count = 0


class _Handle:
    cancelled = False

    def __init__(self) -> None:
        self.job = _Job()

    def update(self, change) -> None:
        change(self.job)


class _Deployer:
    """A stack whose status reads and FAILED resources are scripted.

    ``statuses``: what each delete settles in (``None`` = gone). ``failed``: the resources
    CloudFormation reports FAILED after each of those deletes."""

    def __init__(self, existing=None, *, statuses=(None,), failed=()) -> None:
        self.existing = existing
        self._outcomes = list(statuses)
        self._failed = list(failed)
        self._now = existing.stack_status if existing else None
        self._failed_now: list = []
        self.deletes: list[tuple] = []
        self.eni_passes: list = []

    def describe_stack_or_none(self, _stack):
        return self.existing

    def delete_stack(self, _stack, *, retain=()):
        self.deletes.append(tuple(retain))
        self._now = self._outcomes.pop(0)
        self._failed_now = self._failed.pop(0) if self._failed else []

    def failed_resources(self, _stack):
        return list(self._failed_now)

    def delete_detached_enis(self, resources):
        self.eni_passes.append([r["logical"] for r in resources])

    def stack_status_checked(self, _stack):
        return self._now

    stack_status = stack_status_checked

    def poll_events(self, _stack, _since):
        return []

    def seeder_eni_count(self, _stack):
        return None


class _Source:
    """A source whose slot is in ``state``: (reusable, active, same database, database)."""

    def __init__(self, state=(True, False, True, "app"), *, at=LSN) -> None:
        self.state = state
        self.at = at
        self.writes: list[str] = []

    def __enter__(self):
        return self

    def __exit__(self, *_a):
        return False

    def execute(self, statement, params=None):
        sql = " ".join(str(statement).split())

        class _Result:
            def __init__(self, row):
                self._row = row

            def first(self):
                return self._row

        if "confirmed_flush_lsn::text" in sql:
            return _Result((self.at,))
        if "pg_drop_replication_slot" in sql or sql.startswith("DROP PUBLICATION"):
            self.writes.append(sql)
            return _Result(None)
        if "FROM pg_replication_slots" in sql:
            return _Result(self.state)
        return _Result((1,))


class _Engine:
    def __init__(self, source) -> None:
        self._source = source

    def connect(self):
        return self._source

    def dispose(self) -> None:
        pass


@pytest.fixture
def secret_deletes(monkeypatch):
    calls: list[dict] = []

    def _delete(**kwargs):
        calls.append(kwargs)
        return "deleted"

    monkeypatch.setattr(secrets, "delete_source_secret", _delete)
    return calls


def _source(monkeypatch, source) -> None:
    monkeypatch.setattr(
        cdc_pg_slot, "build_pg_source_write_engine", lambda _cfg, _pw: _Engine(source)
    )


def _run(deployer, **kwargs):
    logs: list[str] = []
    residue: list[str] = []
    steps: list[tuple] = []
    handle = _Handle()
    kwargs.setdefault("on_step", lambda name, value: steps.append((name, value)))
    kwargs.setdefault("source_credentials", ("app_user", "pw"))
    kwargs.setdefault("source_identity", ("pg.example.com", 5432, "app"))
    kwargs.setdefault("region", "us-east-1")
    run_cdc_delete(
        handle,
        stack_name=STACK,
        deployer=deployer,
        on_log=lambda _ts, message: logs.append(message),
        sleep=lambda _s: None,
        delete_timeout_seconds=5.0,
        poll_interval_seconds=0.0,
        on_residue=residue.append,
        **kwargs,
    )
    return handle, logs, residue, steps


# --- a delete that finishes outside the app --------------------------------------------


def test_a_delete_reports_what_a_later_clean_up_needs(monkeypatch, secret_deletes) -> None:
    _source(monkeypatch, _Source())
    params = {**PG_PARAMS, "KafkaTopicPrefix": "app"}
    deployer = _Deployer(CdcStackDiscovery("CREATE_COMPLETE", params, True))
    _handle, _logs, residue, steps = _run(deployer)
    # First, before the delete is submitted: afterwards the stack may be gone.
    assert steps[0] == ("captured", PG_PARAMS)
    assert steps[1:] == [("submitted", True), ("slot", True), ("secret", True)]
    assert residue == []


@pytest.mark.parametrize(
    "secret, deleted", [(secrets.cdc_source_secret_name(STACK), True), ("team/orders", False)]
)
@pytest.mark.parametrize("gone", [False, True])
def test_a_delete_removes_only_the_secret_the_app_made_for_the_stack(
    secret_deletes, gone, secret, deleted
) -> None:
    params = {"EngineType": "mysql", "SourceSecretName": secret}
    deployer = _Deployer(None if gone else CdcStackDiscovery("CREATE_COMPLETE", params, True))
    _handle, logs, residue, steps = _run(deployer, captured=params if gone else None)
    assert [call["stack_name"] for call in secret_deletes] == ([STACK] if deleted else [])
    assert ("secret", True) in steps  # nothing is left either way
    assert residue == []
    assert any(f"'{secret}'" in line for line in logs)


@pytest.mark.parametrize("status, submitted", [
    ("UPDATE_IN_PROGRESS", False),
    ("UPDATE_COMPLETE", False),
    ("DELETE_FAILED", True),  # an earlier delete of it was accepted
])
def test_a_delete_that_was_refused_is_reported_as_not_submitted(status, submitted) -> None:
    class _Refuses(_Deployer):
        def delete_stack(self, _stack, *, retain=()):
            raise CdcDeployError("DeleteStack failed: AccessDenied")

    steps: list = []
    with pytest.raises(CdcDeployError):
        _run(
            _Refuses(CdcStackDiscovery(status, dict(PG_PARAMS), True)),
            on_step=lambda name, value: steps.append((name, value)),
        )
    assert steps == [("captured", PG_PARAMS), ("submitted", submitted)]


def test_the_clean_up_runs_for_a_stack_deleted_outside_the_app(
    monkeypatch, secret_deletes
) -> None:
    source = _Source(at="0/9999999")  # it streamed: no longer where the load created it
    _source(monkeypatch, source)
    deployer = _Deployer(None)
    handle, _logs, residue, steps = _run(
        deployer, captured=dict(PG_PARAMS), submitted_at=SUBMITTED
    )
    assert deployer.deletes == []
    assert any(SLOT in w or "pg_drop_replication_slot" in w for w in source.writes)
    assert f'DROP PUBLICATION IF EXISTS "{PUB}"' in source.writes
    # A secret written after the FIRST delete was submitted belongs to a newer deployment.
    assert [c["not_modified_since"] for c in secret_deletes] == [SUBMITTED]
    assert steps == [("submitted", True), ("slot", True), ("secret", True)]
    assert residue == []
    assert {c.status for c in handle.job.chunks} == {"DONE"}


def test_the_mysql_clean_up_removes_the_secret_only(monkeypatch, secret_deletes) -> None:
    def _never(*_a):
        raise AssertionError("a MySQL source is never written")

    monkeypatch.setattr(cdc_pg_slot, "build_pg_source_write_engine", _never)
    _handle, _logs, _residue, steps = _run(
        _Deployer(None),
        captured={"EngineType": "mysql", "SourceDbHostname": "db.example.com"},
        submitted_at=SUBMITTED,
    )
    assert steps == [("submitted", True), ("secret", True)]
    assert len(secret_deletes) == 1


@pytest.mark.parametrize(
    "state, why",
    [
        ((False, True, True, "app"), "is in use"),
        ((False, False, False, "other"), "belongs to database other"),
        ((False, False, True, "app"), "is not a logical pgoutput slot"),
    ],
)
def test_a_slot_that_may_be_another_migrations_is_left_alone(
    monkeypatch, secret_deletes, state, why
) -> None:
    source = _Source(state)
    _source(monkeypatch, source)
    _handle, logs, residue, steps = _run(
        _Deployer(None), captured=dict(PG_PARAMS), submitted_at=SUBMITTED
    )
    assert source.writes == []
    assert steps == [("submitted", True), ("slot", False)]
    assert secret_deletes == []  # these credentials are what can still drop the slot
    line = next(m for m in logs if m.startswith("WARNING"))
    assert why in line and "If no other migration uses it" in line
    assert f"SELECT pg_drop_replication_slot('{SLOT}')" in line
    assert f'DROP PUBLICATION IF EXISTS "{PUB}"' in line
    assert "if no other migration uses it" in residue[0]


@pytest.mark.parametrize("at, dropped", [(LSN, True), ("0/16B3749", False)])
def test_a_slot_no_stack_streamed_from_is_dropped_only_where_the_load_created_it(
    monkeypatch, secret_deletes, at, dropped
) -> None:
    source = _Source(at=at)
    _source(monkeypatch, source)
    _handle, _logs, _residue, steps = _run(
        _Deployer(None),
        captured=dict(PG_PARAMS),
        submitted_at=SUBMITTED,
        only_statuses=(),
        created_at_lsn=LSN,
        cleanup_source_secret=False,
    )
    assert steps == [("submitted", True), ("slot", dropped)]
    assert bool(source.writes) is dropped
    assert secret_deletes == []


@pytest.mark.parametrize("existing", [None, "DELETE_FAILED"])
def test_a_slot_a_newer_full_load_created_is_kept(
    monkeypatch, secret_deletes, existing
) -> None:
    # The newer load creates it under the same name, also while the stack is being deleted.
    source = _Source(at="0/9999999")
    _source(monkeypatch, source)
    deployer = _Deployer(
        CdcStackDiscovery(existing, dict(PG_PARAMS), True) if existing else None
    )
    created = existing is None

    def _delete(stack, *, retain=()):
        nonlocal created
        created = True
        _Deployer.delete_stack(deployer, stack, retain=retain)

    deployer.delete_stack = _delete
    _handle, logs, residue, steps = _run(
        deployer,
        captured=dict(PG_PARAMS),
        submitted_at=SUBMITTED,
        drop_slot=lambda: not created,
    )
    assert source.writes == []
    assert "slot" not in dict(steps) and dict(steps)["secret"] is True
    assert residue == [] and len(secret_deletes) == 1
    assert any(SLOT in line and "newer Full Load" in line for line in logs)


@pytest.mark.parametrize("status, only, in_use", [
    ("CREATE_COMPLETE", ("DELETE_IN_PROGRESS", "DELETE_FAILED"), True),
    ("UPDATE_ROLLBACK_FAILED", ("DELETE_IN_PROGRESS", "DELETE_FAILED"), True),
    # A slot no stack ever used, and a stack of that name that is going away.
    ("DELETE_FAILED", (), False),
])
def test_the_clean_up_never_touches_a_stack_that_exists_again(
    monkeypatch, secret_deletes, status, only, in_use
) -> None:
    source = _Source()
    _source(monkeypatch, source)
    params = {**PG_PARAMS, "KafkaTopicPrefix": "app"}
    deployer = _Deployer(CdcStackDiscovery(status, params, True))
    steps: list = []
    with pytest.raises(CdcDeployError, match=f"exists \\('{status}'\\)"):
        _run(
            deployer,
            captured=dict(PG_PARAMS),
            submitted_at=SUBMITTED,
            only_statuses=only,
            on_step=lambda name, value: steps.append((name, value)),
        )
    # With the source it reads: a slot on another source is still left.
    assert steps == ([("in_use", PG_PARAMS)] if in_use else [])
    assert deployer.deletes == []
    assert source.writes == [] and secret_deletes == []


def test_a_secret_that_could_not_be_deleted_is_reported(monkeypatch) -> None:
    def _denied(**_kwargs):
        raise secrets.SecretProvisionError("denied")

    monkeypatch.setattr(secrets, "delete_source_secret", _denied)
    _handle, _logs, residue, steps = _run(
        _Deployer(None), captured={"EngineType": "mysql"}, submitted_at=SUBMITTED
    )
    assert steps == [("submitted", True), ("secret", False)]
    assert secrets.cdc_source_secret_name(STACK) in residue[0]


# --- a stack that ends in DELETE_FAILED --------------------------------------------------

SUBNET = {"logical": "ConnectorSubnetA", "physical": "subnet-1", "type": "AWS::EC2::Subnet"}
MSK = {
    "logical": "MskCluster",
    "physical": "arn:aws:kafka:us-east-1:1:cluster/x",
    "type": "AWS::MSK::ServerlessCluster",
}


def test_a_failed_delete_is_retried_without_leaving_anything_behind(secret_deletes) -> None:
    # The first pass failed on the MSK cluster too (a transient error): retaining what
    # failed THEN left a billing cluster with no stack.
    deployer = _Deployer(
        CdcStackDiscovery("CREATE_COMPLETE", {}, True),
        statuses=("DELETE_FAILED", None),
        failed=([SUBNET, MSK], []),
    )
    _handle, _logs, residue, steps = _run(deployer)
    assert deployer.deletes == [(), ()]
    assert deployer.eni_passes == [["ConnectorSubnetA", "MskCluster"]]
    assert residue == []
    assert "retained" not in dict(steps)


def test_only_what_fails_again_is_retained_and_it_is_reported(secret_deletes) -> None:
    deployer = _Deployer(
        CdcStackDiscovery("CREATE_COMPLETE", {}, True),
        statuses=("DELETE_FAILED", "DELETE_FAILED", None),
        failed=([SUBNET, MSK], [SUBNET], []),
    )
    handle, logs, residue, steps = _run(deployer)
    assert deployer.deletes == [(), (), ("ConnectorSubnetA",)]
    assert dict(steps)["retained"] == [SUBNET]
    assert "ConnectorSubnetA (AWS::EC2::Subnet subnet-1)" in residue[0]
    assert any("ConnectorSubnetA (AWS::EC2::Subnet subnet-1)" in m for m in logs)
    assert {c.status for c in handle.job.chunks} == {"DONE"}


def test_a_delete_that_keeps_failing_is_a_failure(secret_deletes) -> None:
    deployer = _Deployer(
        CdcStackDiscovery("CREATE_COMPLETE", {}, True),
        statuses=("DELETE_FAILED", "DELETE_FAILED", "DELETE_FAILED"),
        failed=([SUBNET], [SUBNET], [SUBNET]),
    )
    with pytest.raises(CdcDeployError):
        _run(deployer)
    assert secret_deletes == []
