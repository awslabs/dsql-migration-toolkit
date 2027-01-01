# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Unit tests for durable per-session state (reconnect/resume, Property 4).

Covers the SQLite/in-memory session-state stores and the NiceGUI-agnostic
capture/apply/freshness/signature helpers that re-link a reconnecting browser to
its persisted workbench state (workflow progress, evaluation result, generated
objects, and the Full Load job linkage). No NiceGUI is rendered.
"""

from __future__ import annotations

from datetime import datetime, timezone

from dsql_migrator.core.models import (
    AssessmentReport,
    ColumnDef,
    SourceConnectionConfig,
    SourceInventory,
    SourceType,
    StepStatus,
    TableDef,
    TableSelection,
    TargetInventory,
)
from dsql_migrator.core.session_state_store import (
    InMemorySessionStateStore,
    S3SessionStateStore,
    SessionSnapshot,
    SqliteSessionStateStore,
)
from dsql_migrator.ui.data_migration import DataMigrationState
from dsql_migrator.ui.evaluation import EvaluationResult, EvaluationState
from dsql_migrator.ui.schema_conversion import SchemaConversionState
from dsql_migrator.ui.session import SessionConnectionState
from dsql_migrator.ui.session_persistence import (
    apply_session_snapshot,
    capture_session_snapshot,
    session_is_fresh,
    session_signature,
)
from dsql_migrator.ui.workflow import WorkflowStep, with_status


def _inventory() -> SourceInventory:
    return SourceInventory(
        tables=[
            TableDef(
                name="orders",
                columns=[ColumnDef(name="id", mysql_type="int", nullable=False)],
                primary_key=["id"],
            )
        ]
    )


def _populated_states():
    session = SessionConnectionState()
    eval_state = EvaluationState()
    conv_state = SchemaConversionState()
    migration_state = DataMigrationState()

    session.set_workflow(
        with_status(session.workflow, WorkflowStep.EVALUATION, StepStatus.DONE)
    )
    eval_state.set_result(
        EvaluationResult(
            inventory=_inventory(),
            assessment=AssessmentReport.from_items([]),
            target_inventory=TargetInventory(schemas=[]),
            target_conflicts=[],
        )
    )
    conv_state.generated_node_ids = ["table:orders"]
    conv_state.ticked_node_ids = ["table:orders", "table:customers"]
    conv_state.set_edited_target_ddl(
        "migration_demo.orders",
        'CREATE TABLE "migration_demo"."orders" ("c_bool" smallint)',
    )
    migration_state.job_id = "JOB123"
    migration_state.selection = TableSelection(selected_tables=["orders"])
    migration_state.selection_touched = True
    migration_state.active_substep = "full_load"
    return session, eval_state, conv_state, migration_state


# ---------------------------------------------------------------------------
# Stores
# ---------------------------------------------------------------------------


def test_start_over_clears_all_per_session_stores() -> None:
    # The "Start over" reset relies on every store dropping the session so the
    # next get_or_create() returns a fresh object. Lock that contract.
    from dsql_migrator.ui.data_migration import DataMigrationStore, MigrationType
    from dsql_migrator.ui.evaluation import EvaluationStore
    from dsql_migrator.ui.schema_conversion import SchemaConversionStore
    from dsql_migrator.ui.session import SessionStore

    sid = "reset-me"
    sess_store = SessionStore()
    eval_store = EvaluationStore()
    conv_store = SchemaConversionStore()
    mig_store = DataMigrationStore()

    # Populate distinguishable state.
    s = sess_store.get_or_create(sid)
    s.set_active_view("migration_plan")
    s.set_migration_type("full_load_and_cdc")
    mig_store.get_or_create(sid).set_cdc_infra_inputs({"vpc_id": "vpc-x"})
    conv_store.get_or_create(sid).generated_node_ids = ["table:orders"]

    # Reset: each store drops the session (mirrors _reset_session in app.py).
    for store in (sess_store, eval_store, conv_store, mig_store):
        store.clear(sid)

    # Fresh objects come back with defaults.
    assert sess_store.get_or_create(sid).active_view is None
    assert sess_store.get_or_create(sid).migration_type is MigrationType.FULL_LOAD_ONLY
    assert mig_store.get_or_create(sid).cdc_infra_inputs() == {}
    assert conv_store.get_or_create(sid).generated_node_ids is None


def test_sqlite_session_store_round_trips_a_snapshot(tmp_path) -> None:  # noqa: ANN001
    store = SqliteSessionStateStore(str(tmp_path / "sessions.sqlite"))
    snapshot = SessionSnapshot(session_id="s1", generated_node_ids=["table:orders"])
    store.save(snapshot)

    reopened = SqliteSessionStateStore(str(tmp_path / "sessions.sqlite"))
    loaded = reopened.load("s1")
    assert loaded is not None
    assert loaded.generated_node_ids == ["table:orders"]
    assert reopened.load("missing") is None

    reopened.delete("s1")
    assert reopened.load("s1") is None


def test_sqlite_store_loads_a_snapshot_naming_the_retired_migration_plan_step(
    tmp_path,
) -> None:  # noqa: ANN001
    # THE back-compat guarantee for retiring the Migration plan step. Real persisted
    # snapshots carry workflow.migration_plan, and WorkflowState is extra="forbid" --
    # so if the field were removed, every one of them would fail to validate. The
    # sqlite load had no try/except, so that exception propagated out of build_page and
    # locked the user out of the tool entirely (not merely losing restored progress).
    import json

    store = SqliteSessionStateStore(str(tmp_path / "sessions.sqlite"))
    payload = json.dumps(
        {
            "session_id": "old",
            "workflow": {
                "migration_plan": "DONE",
                "evaluation": "DONE",
                "schema_conversion": "NOT_STARTED",
                "data_migration": "NOT_STARTED",
                "full_load": "NOT_STARTED",
                "cdc": "NOT_STARTED",
                "validation": "NOT_STARTED",
                "cut_over": "NOT_STARTED",
            },
            "migration_type": "full_load_and_cdc",
            "active_view": "migration_plan",
        }
    )
    store._conn.execute(  # noqa: SLF001 - simulate a pre-existing row
        "INSERT INTO sessions (session_id, payload, updated_at) VALUES (?, ?, ?)",
        ("old", payload, "2026-07-01T00:00:00Z"),
    )
    store._conn.commit()  # noqa: SLF001

    loaded = store.load("old")
    assert loaded is not None
    assert loaded.workflow.migration_plan is StepStatus.DONE
    assert loaded.migration_type == "full_load_and_cdc"
    # The parked view survives on the snapshot; app.py redirects it to Evaluation.
    assert loaded.active_view == "migration_plan"


def test_sqlite_store_degrades_on_an_unreadable_snapshot(tmp_path) -> None:  # noqa: ANN001
    # A payload that cannot validate (e.g. a field holding a value this build cannot
    # read) must be IGNORED, not raise: the exception used to propagate out of
    # build_page and break the page. (One whose only problem is fields this build does
    # not know is restored without them: test_g178_session_rollback.)
    store = SqliteSessionStateStore(str(tmp_path / "sessions.sqlite"))
    store._conn.execute(  # noqa: SLF001
        "INSERT INTO sessions (session_id, payload, updated_at) VALUES (?, ?, ?)",
        ("bad", '{"session_id": "bad", "preserve_foreign_keys": "maybe"}', "2026-07-01Z"),
    )
    store._conn.commit()  # noqa: SLF001
    assert store.load("bad") is None  # degraded, no exception


# ---------------------------------------------------------------------------
# S3-backed store (durable across a Fargate task replacement)
# ---------------------------------------------------------------------------


class _S3Error(Exception):
    """A boto3-shaped S3 error carrying an Error.Code for absence detection."""

    def __init__(self, code: str, msg: str = "") -> None:
        super().__init__(f"{code}: {msg}")
        self.response = {"Error": {"Code": code}}


# The account that owns the fakes' buckets: every request must assert it as the owner
# (ExpectedBucketOwner, a required keyword below), as the store reads it from STS.
_OWNER = "123456789012"


class _OwnerSts:
    def get_caller_identity(self):
        return {"Account": _OWNER}


_OWNER_STS = _OwnerSts()


def _owned(owner: str) -> None:
    """A request reaches the fakes' buckets only as their owner's (S3 answers 403 otherwise)."""
    if owner != _OWNER:
        raise _S3Error("AccessDenied", "the expected bucket owner differs")


class _Body:
    def __init__(self, data: bytes) -> None:
        self._data = data

    def read(self) -> bytes:
        return self._data


class _FakePaginator:
    def __init__(self, objects: dict) -> None:
        self._objects = objects

    def paginate(self, *, Bucket, ExpectedBucketOwner, Prefix=""):  # noqa: N803
        _owned(ExpectedBucketOwner)
        contents = [
            {"Key": key, "LastModified": lm}
            for key, (_, lm) in self._objects.items()
            if key.startswith(Prefix)
        ]
        # Two pages so the store's pagination handling is exercised.
        yield {"Contents": contents[:1]}
        yield {"Contents": contents[1:]}


class _FakeS3:
    """A minimal in-memory S3 double for :class:`S3SessionStateStore` tests."""

    def __init__(self, *, buckets=("b",), put_error=None) -> None:
        self._objects: dict = {}
        self._buckets = set(buckets)
        self._put_error = put_error
        self._clock = 0
        self.created_buckets: list[str] = []

    def head_bucket(self, *, Bucket, ExpectedBucketOwner):  # noqa: N803
        if Bucket not in self._buckets:
            raise _S3Error("404", "Not Found")
        _owned(ExpectedBucketOwner)

    def create_bucket(self, *, Bucket, **_kw):  # noqa: N803 - takes no expected owner
        self._buckets.add(Bucket)
        self.created_buckets.append(Bucket)

    def put_object(self, *, Bucket, Key, Body, ExpectedBucketOwner, **_kw):  # noqa: N803
        _owned(ExpectedBucketOwner)
        if self._put_error is not None:
            raise self._put_error
        self._clock += 1
        last_modified = datetime(2026, 7, 11, 0, 0, 0, self._clock, tzinfo=timezone.utc)
        self._objects[Key] = (bytes(Body), last_modified)

    def get_object(self, *, Bucket, Key, ExpectedBucketOwner):  # noqa: N803
        _owned(ExpectedBucketOwner)
        if Key not in self._objects:
            raise _S3Error("NoSuchKey", "Not Found")
        body, _ = self._objects[Key]
        return {"Body": _Body(body)}

    def delete_object(self, *, Bucket, Key, ExpectedBucketOwner):  # noqa: N803
        _owned(ExpectedBucketOwner)
        self._objects.pop(Key, None)

    def get_paginator(self, _name):
        return _FakePaginator(self._objects)


def test_s3_session_store_round_trips_and_deletes() -> None:
    fake = _FakeS3(buckets=("b",))
    store = S3SessionStateStore("b", sts_client=_OWNER_STS, s3_client=fake)
    store.save(SessionSnapshot(session_id="s1", generated_node_ids=["table:orders"]))

    loaded = store.load("s1")
    assert loaded is not None
    assert loaded.generated_node_ids == ["table:orders"]
    # A missing session is a normal None (NoSuchKey), not an error.
    assert store.load("missing") is None

    store.delete("s1")
    assert store.load("s1") is None


def test_s3_session_store_creates_bucket_when_absent() -> None:
    # Self-provisioning: if the managed bucket is not there yet, the store creates
    # it (idempotent) on first save -- no separate setup step for the customer.
    fake = _FakeS3(buckets=())
    store = S3SessionStateStore("b", region="ap-northeast-2", sts_client=_OWNER_STS, s3_client=fake)
    store.save(SessionSnapshot(session_id="s1"))
    assert "b" in fake.created_buckets
    assert store.load("s1") is not None


def test_s3_session_store_prune_keeps_most_recent() -> None:
    fake = _FakeS3(buckets=("b",))
    store = S3SessionStateStore("b", sts_client=_OWNER_STS, s3_client=fake)
    for sid in ("old1", "old2", "new1"):  # saved in order -> new1 is most recent
        store.save(SessionSnapshot(session_id=sid))

    deleted = store.prune(1)  # keep only the single newest
    assert set(deleted) == {"old1", "old2"}
    assert store.load("new1") is not None
    assert store.load("old1") is None


def test_s3_session_store_save_is_best_effort_on_error() -> None:
    # A transient S3 error on save must be swallowed so the live UI never breaks;
    # persistence merely degrades (a later load finds nothing).
    fake = _FakeS3(buckets=("b",), put_error=_S3Error("SlowDown", "throttled"))
    store = S3SessionStateStore("b", sts_client=_OWNER_STS, s3_client=fake)
    store.save(SessionSnapshot(session_id="s1"))  # must NOT raise
    assert store.load("s1") is None


def test_s3_session_store_save_swallows_serialization_error() -> None:
    # Even a failure to SERIALIZE the snapshot must not escape save() (the store's
    # "never raised to the caller" contract): serialization is guarded inside the try.
    class _BoomSnapshot:
        session_id = "s1"

        def model_dump_json(self) -> str:
            raise ValueError("cannot serialize")

    fake = _FakeS3(buckets=("b",))
    store = S3SessionStateStore("b", sts_client=_OWNER_STS, s3_client=fake)
    store.save(_BoomSnapshot())  # must NOT raise
    assert store.load("s1") is None  # nothing was written


def test_a_background_s3_store_uploads_off_the_caller_and_coalesces() -> None:
    """Every navigation and AI turn saved -- serialized the whole Evaluation result and
    waited for the PUT -- on the UI's event loop. In background mode save() only queues;
    one session's saves coalesce; a load reads a queued one; delete and prune wait."""
    import threading

    gate = threading.Event()

    class _SlowS3(_FakeS3):
        puts: list = []

        def put_object(self, **kwargs):  # noqa: N803
            gate.wait(5)
            type(self).puts.append(kwargs["Key"])
            return super().put_object(**kwargs)

    import time

    fake = _SlowS3(buckets=("b",))
    store = S3SessionStateStore("b", sts_client=_OWNER_STS, s3_client=fake, background=True)
    started = time.monotonic()
    store.save(SessionSnapshot(session_id="s1", generated_node_ids=["table:a"]))
    # The first PUT is in flight (held by the gate) before the next saves queue.
    for _ in range(500):
        if store._writer._inflight is not None:  # noqa: SLF001
            break
        time.sleep(0.002)
    for name in ("table:b", "table:c", "table:d"):
        store.save(SessionSnapshot(session_id="s1", generated_node_ids=[name]))
    # Every save returned while the PUT was still held: nothing waits on S3.
    assert time.monotonic() - started < 1.0 and _SlowS3.puts == []
    # Read-your-writes before anything reached S3.
    assert store.load("s1").generated_node_ids == ["table:d"]
    gate.set()
    assert store.flush(timeout=5)
    assert store.load("s1").generated_node_ids == ["table:d"]
    # Coalesced: the one in flight, then only the newest -- b and c never reach S3.
    assert len(_SlowS3.puts) == 2
    # A Start over is not undone by a late upload.
    gate.clear()
    store.save(SessionSnapshot(session_id="s1", generated_node_ids=["table:c"]))
    gate.set()
    store.delete("s1")
    assert store.flush(timeout=5)
    assert store.load("s1") is None


def test_config_reads_session_state_bucket_env() -> None:
    from dsql_migrator.config import load_config

    cfg = load_config({"DSQL_MIGRATOR_SESSION_STATE_BUCKET": "my-bucket"})
    assert cfg.session_state_bucket == "my-bucket"
    assert load_config({}).session_state_bucket is None  # default unset


# ---------------------------------------------------------------------------
# capture / apply
# ---------------------------------------------------------------------------


def test_capture_then_apply_restores_full_session() -> None:
    session, eval_state, conv_state, migration_state = _populated_states()
    store = InMemorySessionStateStore()
    store.save(
        capture_session_snapshot(
            "s1", session, eval_state, conv_state, migration_state
        )
    )

    s2 = SessionConnectionState()
    e2 = EvaluationState()
    c2 = SchemaConversionState()
    m2 = DataMigrationState()
    snapshot = store.load("s1")
    assert snapshot is not None
    apply_session_snapshot(snapshot, s2, e2, c2, m2)

    assert getattr(s2.workflow, "evaluation") is StepStatus.DONE
    assert e2.result is not None
    assert [t.name for t in e2.result.inventory.tables] == ["orders"]
    assert c2.generated_node_ids == ["table:orders"]
    assert c2.ticked_node_ids == ["table:orders", "table:customers"]
    assert (
        c2.get_edited_target_ddl("migration_demo.orders")
        == 'CREATE TABLE "migration_demo"."orders" ("c_bool" smallint)'
    )
    assert m2.job_id == "JOB123"
    assert m2.selection.selected_tables == ["orders"]
    assert m2.selection_touched is True
    assert m2.active_substep == "full_load"


def test_preserve_foreign_keys_toggle_round_trips_and_defaults_true() -> None:
    # The "Preserve foreign keys" choice must survive a reconnect/restart: otherwise a
    # restored session silently re-enables FK preservation and the post-load / cut-over
    # pass would (re)create foreign keys the user deliberately dropped.
    from dsql_migrator.core.session_state_store import SessionSnapshot

    session, eval_state, conv_state, migration_state = _populated_states()
    conv_state.preserve_foreign_keys = False
    snapshot = capture_session_snapshot(
        "s1", session, eval_state, conv_state, migration_state
    )
    assert snapshot.preserve_foreign_keys is False

    c2 = SchemaConversionState()
    assert c2.preserve_foreign_keys is True  # app default before restore
    apply_session_snapshot(
        snapshot, SessionConnectionState(), EvaluationState(), c2, DataMigrationState()
    )
    assert c2.preserve_foreign_keys is False  # the strip-FKs choice is restored

    # An older snapshot lacking the field restores to preserve-by-default (True), and
    # apply overwrites (not merely leaves) the toggle so a False never lingers.
    old = SessionSnapshot(session_id="s1")
    assert old.preserve_foreign_keys is True
    c3 = SchemaConversionState()
    c3.preserve_foreign_keys = False
    apply_session_snapshot(
        old, SessionConnectionState(), EvaluationState(), c3, DataMigrationState()
    )
    assert c3.preserve_foreign_keys is True


def test_ai_conversation_round_trips_through_a_snapshot() -> None:
    # The AI transcript is durable: it survives an app restart (snapshot round-trip),
    # not just a browser refresh. Credential-free content only.
    from dsql_migrator.core.models import AiConversation, AiScope
    from dsql_migrator.ui.session_persistence import session_signature

    session = SessionConnectionState()
    session.ai_conversation = AiConversation(
        messages=[
            {"role": "user", "text": "How do I convert orders?"},
            {"role": "assistant", "text": "Use IDENTITY."},
            {
                "role": "event", "text": "Assessment complete", "status": "success",
                "kind": "assessment",
                "data": {"auto": 2, "manual": 38, "unsupported": 15},
            },
        ],
        active_scope=AiScope(scope_id="general", title="AI assistant"),
        visible=True,
    )
    eval_state = EvaluationState()
    conv_state = SchemaConversionState()
    migration_state = DataMigrationState()
    snapshot = capture_session_snapshot(
        "s1", session, eval_state, conv_state, migration_state
    )

    s2 = SessionConnectionState()
    apply_session_snapshot(
        snapshot, s2, EvaluationState(), SchemaConversionState(), DataMigrationState()
    )
    # Transcript, event data, active scope, and open state all survive.
    assert [m["text"] for m in s2.ai_conversation.messages] == [
        "How do I convert orders?", "Use IDENTITY.", "Assessment complete"
    ]
    assert s2.ai_conversation.messages[2]["data"] == {
        "auto": 2, "manual": 38, "unsupported": 15
    }
    assert s2.ai_conversation.active_scope.scope_id == "general"
    assert s2.ai_conversation.visible is True
    # The restored transcript is an independent deep copy of the snapshot's.
    s2.ai_conversation.messages.append({"role": "user", "text": "x"})
    assert len(snapshot.ai_conversation.messages) == 3

    # A new chat turn changes the signature, so the persistence hook saves it.
    base = session_signature(session, eval_state, conv_state, migration_state)
    session.ai_conversation.messages.append({"role": "user", "text": "another"})
    assert (
        session_signature(session, eval_state, conv_state, migration_state) != base
    )


def test_cdc_state_round_trips() -> None:
    session, eval_state, conv_state, migration_state = _populated_states()
    migration_state.set_cdc_start_mode("manual")
    migration_state.set_cdc_start_position(
        gtid="3E11FA47-71CA-11E1-9E33-C80AA9429562:1-5"
    )
    migration_state.set_lob_exclusion("app.orders", "notes", True)
    migration_state.set_lob_exclusion("app.orders", "avatar", True)
    migration_state.set_cdc_connector_names(["src", "sink"])

    snapshot = capture_session_snapshot(
        "s1", session, eval_state, conv_state, migration_state
    )
    assert snapshot.cdc_start_gtid == "3E11FA47-71CA-11E1-9E33-C80AA9429562:1-5"
    assert snapshot.cdc_lob_exclusions == ["app.orders:avatar", "app.orders:notes"]
    assert snapshot.cdc_connector_names == ["src", "sink"]

    m2 = DataMigrationState()
    apply_session_snapshot(snapshot, SessionConnectionState(), EvaluationState(),
                           SchemaConversionState(), m2)
    override = m2.cdc_start_override()
    assert override is not None
    assert override.gtid_executed == "3E11FA47-71CA-11E1-9E33-C80AA9429562:1-5"
    assert m2.lob_exclusions() == {"app.orders": {"notes", "avatar"}}
    assert m2.cdc_connector_names == ["src", "sink"]


def test_cdc_deploy_job_id_round_trips_for_reconnect() -> None:
    # Regression: after an app restart the CDC pipeline's stage breakdown vanished
    # because the deploy-job link was not persisted. The job id + which operation
    # it is (kind) must survive a restore so the CDC card keeps rendering stages.
    session, eval_state, conv_state, migration_state = _populated_states()
    migration_state.set_cdc_deploy_job_id("cdc-job-123", kind="start")

    snapshot = capture_session_snapshot(
        "s1", session, eval_state, conv_state, migration_state
    )
    assert snapshot.cdc_deploy_job_id == "cdc-job-123"
    assert snapshot.cdc_action_kind == "start"

    m2 = DataMigrationState()
    apply_session_snapshot(snapshot, SessionConnectionState(), EvaluationState(),
                           SchemaConversionState(), m2)
    assert m2.cdc_deploy_job_id == "cdc-job-123"
    assert m2.cdc_action_kind == "start"


def test_cdc_ops_window_start_round_trips_for_reconnect() -> None:
    # The Full Load watermark that scopes per-table CDC applied-ops (I/U/D) must
    # survive a reconnect, so the counts keep measuring only post-Full-Load events
    # instead of falling back to the metric's fixed trailing window (which would sum
    # prior CDC runs on the same stack).
    from datetime import datetime, timezone

    session, eval_state, conv_state, migration_state = _populated_states()
    ts = datetime(2026, 8, 24, 3, 4, 5, tzinfo=timezone.utc)
    migration_state.set_cdc_ops_window_start(ts)
    started = migration_state.cdc_last_start_at = datetime(2026, 8, 24, 5, tzinfo=timezone.utc)

    snapshot = capture_session_snapshot(
        "s1", session, eval_state, conv_state, migration_state
    )
    assert snapshot.cdc_ops_window_start == ts

    m2 = DataMigrationState()
    apply_session_snapshot(snapshot, SessionConnectionState(), EvaluationState(),
                           SchemaConversionState(), m2)
    assert m2.cdc_ops_window_start == ts and m2.cdc_last_start_at == started


def test_teardown_reconnect_drops_stale_connectors_and_job_link() -> None:
    # Regression: after a completed Stop/Delete, a RECONNECT must NOT restore the
    # finished lifecycle-job link or the (now-gone) connector names -- otherwise the
    # CDC card clung to the old "Infrastructure deleted" log and classified the
    # pipeline off stale connector names, so it never surfaced the "Deploy CDC
    # infrastructure" action. The stack identity IS kept so the fresh AWS phase probe
    # knows which stack to check (absent -> Deploy, infra -> Start).
    for kind in ("delete", "stop"):
        session, eval_state, conv_state, migration_state = _populated_states()
        migration_state.set_cdc_connector_names(["src", "sink"])
        migration_state.set_cdc_deploy_job_id("cdc-teardown-1", kind=kind)
        migration_state.set_cdc_stack_name("mysql-dsql-cdc-seoul-test")

        snapshot = capture_session_snapshot(
            "s1", session, eval_state, conv_state, migration_state
        )
        assert snapshot.cdc_action_kind == kind
        assert snapshot.cdc_deploy_job_id == "cdc-teardown-1"
        assert snapshot.cdc_connector_names == ["src", "sink"]

        m2 = DataMigrationState()
        apply_session_snapshot(snapshot, SessionConnectionState(), EvaluationState(),
                               SchemaConversionState(), m2)
        assert m2.cdc_deploy_job_id is None, kind  # stale finished job NOT restored
        assert m2.cdc_connector_names == [], kind  # stale connectors NOT restored
        assert m2.cdc_stack_name == "mysql-dsql-cdc-seoul-test", kind  # stack id kept


def test_pre_cdc_deploy_job_snapshot_restores_without_link() -> None:
    # Older snapshots (and sessions that never started a CDC op) have no deploy
    # job: the fields default to None and restore leaves the link unset.
    snapshot = SessionSnapshot(session_id="s1")
    assert snapshot.cdc_deploy_job_id is None
    assert snapshot.cdc_action_kind is None
    m2 = DataMigrationState()
    apply_session_snapshot(snapshot, SessionConnectionState(), EvaluationState(),
                           SchemaConversionState(), m2)
    assert m2.cdc_deploy_job_id is None
    assert m2.cdc_action_kind is None


def test_ai_assist_preference_round_trips_for_reconnect() -> None:
    # The AI Assist toggle (+ Bedrock model/region) must survive a restart instead
    # of resetting to off, so a reconnecting user keeps their choice. Non-secret.
    from dsql_migrator.ui.ai_assist import build_ai_assist_config

    session, eval_state, conv_state, migration_state = _populated_states()
    session.set_ai_assist(
        build_ai_assist_config(
            enabled=True, model_id="global.anthropic.claude-opus-4-8", region="us-west-2"
        )
    )

    snapshot = capture_session_snapshot(
        "s1", session, eval_state, conv_state, migration_state
    )
    assert snapshot.ai_assist_enabled is True
    assert snapshot.ai_assist_model_id == "global.anthropic.claude-opus-4-8"
    assert snapshot.ai_assist_region == "us-west-2"

    s2 = SessionConnectionState()
    apply_session_snapshot(snapshot, s2, EvaluationState(),
                           SchemaConversionState(), DataMigrationState())
    assert s2.ai_assist.enabled is True
    assert s2.ai_assist.model_id == "global.anthropic.claude-opus-4-8"
    assert s2.ai_assist.region == "us-west-2"


def test_restore_reasserts_ai_preference_but_never_its_verification() -> None:
    # The bug this pins: the PREFERENCE is durable, the CAPABILITY is not. A session
    # that had a green verified AI must come back "unverified" -- Bedrock authorization
    # is a point-in-time fact about credentials that may have expired (or lost the
    # bedrock:InvokeModel grant) while the snapshot sat on disk. Restoring it as
    # verified is what made the header claim "AI assist: On" while every reply failed.
    from dsql_migrator.ui.ai_assist import AI_UNVERIFIED, ai_availability
    from dsql_migrator.ui.ai_assist import build_ai_assist_config

    session, eval_state, conv_state, migration_state = _populated_states()
    session.set_ai_assist(build_ai_assist_config(enabled=True))
    session.set_ai_verified(True)  # a clean preflight passed before the restart

    snapshot = capture_session_snapshot(
        "s1", session, eval_state, conv_state, migration_state
    )
    # Nothing about the verdict is persisted -- there is no field for it by design.
    assert not hasattr(snapshot, "ai_verified")

    s2 = SessionConnectionState()
    apply_session_snapshot(snapshot, s2, EvaluationState(),
                           SchemaConversionState(), DataMigrationState())
    assert s2.ai_assist.enabled is True          # intent survives
    assert s2.ai_verified is None                # capability does NOT
    assert ai_availability(s2) == AI_UNVERIFIED   # so the UI makes no green claim


def test_aws_profile_round_trips_so_restore_keeps_the_credential_identity() -> None:
    # The profile is the identity every AWS client (including Bedrock) is built with.
    # Restoring "AI on" WITHOUT it silently switched a session to the environment
    # credential chain, so AI that worked under a named profile came back denied.
    session, eval_state, conv_state, migration_state = _populated_states()
    session.set_aws_profile("migration-admin")

    snapshot = capture_session_snapshot(
        "s1", session, eval_state, conv_state, migration_state
    )
    assert snapshot.aws_profile == "migration-admin"

    s2 = SessionConnectionState()
    apply_session_snapshot(snapshot, s2, EvaluationState(),
                           SchemaConversionState(), DataMigrationState())
    assert s2.aws_profile == "migration-admin"


def test_aws_profile_change_is_in_the_dirty_signature() -> None:
    # Switching credential identity must trigger a save (it is persisted now).
    session, eval_state, conv_state, migration_state = _populated_states()
    before = session_signature(session, eval_state, conv_state, migration_state)
    session.set_aws_profile("other-profile")
    after = session_signature(session, eval_state, conv_state, migration_state)
    assert before != after


def test_ai_assist_off_snapshot_restores_as_off() -> None:
    # An AI-off session (the default) restores with the toggle still off.
    snapshot = SessionSnapshot(session_id="s1")
    assert snapshot.ai_assist_enabled is False
    s2 = SessionConnectionState()
    apply_session_snapshot(snapshot, s2, EvaluationState(),
                           SchemaConversionState(), DataMigrationState())
    assert s2.ai_assist.enabled is False


def test_session_signature_changes_on_ai_assist_toggle() -> None:
    from dsql_migrator.ui.ai_assist import build_ai_assist_config

    session, eval_state, conv_state, migration_state = _populated_states()
    sig1 = session_signature(session, eval_state, conv_state, migration_state)
    session.set_ai_assist(build_ai_assist_config(enabled=True))
    sig2 = session_signature(session, eval_state, conv_state, migration_state)
    assert sig2 != sig1


def test_cdc_start_mode_round_trips() -> None:
    session, eval_state, conv_state, migration_state = _populated_states()
    migration_state.set_cdc_start_mode("manual")
    migration_state.set_cdc_start_position(gtid="x:1")
    snapshot = capture_session_snapshot(
        "s1", session, eval_state, conv_state, migration_state
    )
    assert snapshot.cdc_start_mode == "manual"
    m2 = DataMigrationState()
    apply_session_snapshot(snapshot, SessionConnectionState(), EvaluationState(),
                           SchemaConversionState(), m2)
    assert m2.cdc_start_mode() == "manual"
    assert m2.cdc_start_override() is not None


def test_migration_type_chosen_round_trips() -> None:
    # The journey header hides its migration-type banner until the user has actually
    # chosen, so the "chosen" latch has to survive a restart -- otherwise a reconnect
    # would drop the banner on a session that had already picked its type.
    session, eval_state, conv_state, migration_state = _populated_states()
    migration_state.bind_session(session)
    session.set_migration_type("full_load_and_cdc")
    assert session.migration_type_chosen() is True

    snapshot = capture_session_snapshot(
        "s1", session, eval_state, conv_state, migration_state
    )
    assert snapshot.migration_type_chosen is True

    s2, m2 = SessionConnectionState(), DataMigrationState()
    apply_session_snapshot(snapshot, s2, EvaluationState(), SchemaConversionState(), m2)
    assert s2.migration_type_chosen() is True
    assert s2.migration_type.value == "full_load_and_cdc"


def test_restore_does_not_fake_a_choice_that_never_happened() -> None:
    """A session that never chose must NOT come back looking as if it had.

    ``apply_session_snapshot`` replays the persisted type through
    ``set_migration_type``, which latches "the user chose this" -- so without
    re-asserting the persisted flag afterwards, every restore would turn the
    full-load-only DEFAULT into an apparent decision and the banner would reappear on
    Evaluation. Older snapshots (no such field) restore as False for the same reason.
    """
    session, eval_state, conv_state, migration_state = _populated_states()
    assert session.migration_type_chosen() is False  # untouched default

    snapshot = capture_session_snapshot(
        "s1", session, eval_state, conv_state, migration_state
    )
    assert snapshot.migration_type_chosen is False
    assert snapshot.migration_type == "full_load_only"  # the type is still captured

    s2, m2 = SessionConnectionState(), DataMigrationState()
    apply_session_snapshot(snapshot, s2, EvaluationState(), SchemaConversionState(), m2)
    assert s2.migration_type_chosen() is False
    assert s2.migration_type.value == "full_load_only"

    # An OLD snapshot payload lacking the field entirely behaves the same way.
    legacy = snapshot.model_dump()
    legacy.pop("migration_type_chosen")
    from dsql_migrator.core.session_state_store import SessionSnapshot as _Snap

    s3, m3 = SessionConnectionState(), DataMigrationState()
    apply_session_snapshot(
        _Snap.model_validate(legacy), s3, EvaluationState(), SchemaConversionState(), m3
    )
    assert s3.migration_type_chosen() is False


def test_session_signature_changes_when_the_type_is_first_chosen() -> None:
    # Choosing the value that was ALREADY the default still changes what the UI shows
    # (the banner appears), so it must dirty the signature or the flag never persists.
    session, eval_state, conv_state, migration_state = _populated_states()
    migration_state.bind_session(session)
    sig1 = session_signature(session, eval_state, conv_state, migration_state)
    session.set_migration_type("full_load_only")  # same value, but now an explicit choice
    sig2 = session_signature(session, eval_state, conv_state, migration_state)
    assert sig2 != sig1


def test_prereq_gated_mode_round_trips() -> None:
    # The prerequisite REPORTS are deliberately not persisted, so the run-guard
    # excuses an absent report once a run exists. That excuse must be scoped to the
    # mode that actually cleared the gate -- otherwise a Full-load-only run, after a
    # restart, would let a switch to a CDC type inherit its pass and reach Start CDC
    # with the binary-log format never checked. So the gated MODE must survive.
    from dsql_migrator.core.models import MigrationMode

    session, eval_state, conv_state, migration_state = _populated_states()
    migration_state.set_prereq_gated_mode(MigrationMode.FULL_LOAD)
    snapshot = capture_session_snapshot(
        "s1", session, eval_state, conv_state, migration_state
    )
    assert snapshot.migration_prereq_gated_mode == MigrationMode.FULL_LOAD.value

    m2 = DataMigrationState()
    apply_session_snapshot(snapshot, SessionConnectionState(), EvaluationState(),
                           SchemaConversionState(), m2)
    assert m2.prereq_gated_mode is MigrationMode.FULL_LOAD


def test_prereq_gated_mode_absent_or_unknown_restores_as_none() -> None:
    # Back-compat: snapshots written before this field existed (and any unrecognized
    # value) must restore as None, which keeps the lenient "a run exists, don't
    # re-block an absent report" behavior -- a reconnect is never hard-blocked by it.
    session, eval_state, conv_state, migration_state = _populated_states()
    snapshot = capture_session_snapshot(
        "s1", session, eval_state, conv_state, migration_state
    )
    assert snapshot.migration_prereq_gated_mode is None

    m2 = DataMigrationState()
    apply_session_snapshot(snapshot, SessionConnectionState(), EvaluationState(),
                           SchemaConversionState(), m2)
    assert m2.prereq_gated_mode is None

    bogus = snapshot.model_copy(update={"migration_prereq_gated_mode": "NOT_A_MODE"})
    m3 = DataMigrationState()
    apply_session_snapshot(bogus, SessionConnectionState(), EvaluationState(),
                           SchemaConversionState(), m3)
    assert m3.prereq_gated_mode is None


def test_session_signature_changes_on_prereq_gated_mode() -> None:
    # The dirty-checked signature gates the save, so a change that is only the gated
    # mode must still trigger a persist -- otherwise the field silently never lands.
    from dsql_migrator.core.models import MigrationMode

    session, eval_state, conv_state, migration_state = _populated_states()
    sig1 = session_signature(session, eval_state, conv_state, migration_state)
    migration_state.set_prereq_gated_mode(MigrationMode.CDC)
    sig2 = session_signature(session, eval_state, conv_state, migration_state)
    assert sig2 != sig1


def test_cdc_stack_name_and_infra_inputs_round_trip() -> None:
    # A reconnecting session must recover which cdc-stack it owns + the VpcId it
    # deployed with, so re-probing AWS can recover the live phase (not a blank
    # Deploy form). cdc_infra_inputs reads through to the bound session.
    session, eval_state, conv_state, migration_state = _populated_states()
    migration_state.bind_session(session)
    assert migration_state.set_cdc_stack_name("mysql-dsql-cdc-orders") is True
    migration_state.set_cdc_infra_inputs(
        {"vpc_id": "vpc-0abc", "connector_subnet_ids": "subnet-a,subnet-b"}
    )

    snapshot = capture_session_snapshot(
        "s1", session, eval_state, conv_state, migration_state
    )
    assert snapshot.cdc_stack_name == "mysql-dsql-cdc-orders"
    assert snapshot.cdc_infra_inputs["vpc_id"] == "vpc-0abc"

    s2 = SessionConnectionState()
    m2 = DataMigrationState()
    m2.bind_session(s2)
    apply_session_snapshot(snapshot, s2, EvaluationState(), SchemaConversionState(), m2)
    assert m2.cdc_stack_name == "mysql-dsql-cdc-orders"
    assert m2.cdc_infra_inputs()["vpc_id"] == "vpc-0abc"
    assert m2.cdc_infra_inputs()["connector_subnet_ids"] == "subnet-a,subnet-b"


def test_target_connection_and_unlock_round_trip_for_reconnect() -> None:
    # On reconnect the CDC card must be able to re-probe AWS, which needs the
    # (non-secret) target endpoint+region restored, and the workflow must stay
    # unlocked. Source is NOT persisted (it carries a secret).
    from dsql_migrator.core.models import TargetConnectionConfig

    session, eval_state, conv_state, migration_state = _populated_states()
    session.set_target(
        TargetConnectionConfig(
            cluster_endpoint="grto.dsql.us-east-1.on.aws",
            region="us-east-1",
            database="postgres",
            username="admin",
        )
    )
    # Latch unlock as if both connections had been verified this session.
    session.set_source_verified(True)
    session.set_target_verified(True)
    assert session.workflow_unlocked() is True

    snapshot = capture_session_snapshot(
        "s1", session, eval_state, conv_state, migration_state
    )
    assert snapshot.target_endpoint == "grto.dsql.us-east-1.on.aws"
    assert snapshot.target_region == "us-east-1"
    assert snapshot.workflow_unlocked is True

    s2 = SessionConnectionState()
    m2 = DataMigrationState()
    m2.bind_session(s2)
    assert s2.workflow_unlocked() is False
    apply_session_snapshot(snapshot, s2, EvaluationState(), SchemaConversionState(), m2)
    # Target restored (enables the read-only CDC phase probe) ...
    assert s2.target_config is not None
    assert s2.target_config.region == "us-east-1"
    assert s2.target_config.cluster_endpoint == "grto.dsql.us-east-1.on.aws"
    # ... and the workflow is navigable again ...
    assert s2.workflow_unlocked() is True
    # ... but the source secret is NOT restored (re-tested on Connect).
    assert s2.source_config is None
    # target_verified is not blindly restored -- the user re-tests on Connect.
    assert s2.target_verified is False


def test_source_type_hint_round_trips_for_postgres_reconnect() -> None:
    # The NON-SECRET source connection (engine + host/port/database/username) is
    # persisted so a reconnect PRE-FILLS the Connect form, mirroring the target -- only
    # the PASSWORD is re-entered (never persisted, Property 7). The engine also no
    # longer snaps back to MySQL for a PostgreSQL migration.
    session, eval_state, conv_state, migration_state = _populated_states()
    session.set_source(
        SourceConnectionConfig(
            source_type=SourceType.POSTGRES,
            host="pg.example",
            port=5432,
            database="app",
            username="u",
        ),
        None,
    )
    snap = capture_session_snapshot(
        "s1", session, eval_state, conv_state, migration_state
    )
    assert snap.source_type == "postgres"
    assert snap.source_host == "pg.example"

    s2 = SessionConnectionState()
    m2 = DataMigrationState()
    m2.bind_session(s2)
    apply_session_snapshot(snap, s2, EvaluationState(), SchemaConversionState(), m2)
    # The non-secret source connection is restored (Connect pre-fills it) ...
    assert s2.source_config is not None
    assert s2.source_config.source_type is SourceType.POSTGRES
    assert s2.source_config.host == "pg.example"
    assert s2.source_config.port == 5432
    assert s2.source_config.database == "app"
    assert s2.source_config.username == "u"
    # ... but NOT the password (re-entered on Connect), and it stays unverified so the
    # nav gate still requires a re-test.
    assert s2.source_password is None
    assert s2.source_verified is False


def test_source_type_hint_absent_on_old_snapshot_defaults_mysql() -> None:
    # Byte-identity for MySQL: a session with NO source set (an older snapshot predates
    # the field, or the source was never reconnected) captures source_type=None and
    # restores with NO engine hint, so Connect keeps its MySQL default. A MySQL source
    # round-trips as "mysql" and restores as the MySQL hint -- neither disturbs the
    # historical default path.
    session, eval_state, conv_state, migration_state = _populated_states()
    # No source set -> nothing to persist.
    snap = capture_session_snapshot(
        "s1", session, eval_state, conv_state, migration_state
    )
    assert snap.source_type is None

    s2 = SessionConnectionState()
    m2 = DataMigrationState()
    m2.bind_session(s2)
    apply_session_snapshot(snap, s2, EvaluationState(), SchemaConversionState(), m2)
    assert s2.restored_source_type is None  # MySQL default path unchanged

    # A MySQL source persists its kind as "mysql" and restores as the MySQL hint.
    session.set_source(
        SourceConnectionConfig(source_type=SourceType.MYSQL, host="my.example"), None
    )
    mysql_snap = capture_session_snapshot(
        "s1", session, eval_state, conv_state, migration_state
    )
    assert mysql_snap.source_type == "mysql"

    s3 = SessionConnectionState()
    m3 = DataMigrationState()
    m3.bind_session(s3)
    apply_session_snapshot(
        mysql_snap, s3, EvaluationState(), SchemaConversionState(), m3
    )
    # The MySQL source's non-secret coordinates round-trip into source_config (the
    # engine now comes from the restored config, and the password is not restored).
    assert s3.source_config is not None
    assert s3.source_config.source_type is SourceType.MYSQL
    assert s3.source_config.host == "my.example"
    assert s3.source_password is None


def test_active_view_round_trips_for_reconnect() -> None:
    # The last-viewed step must be restored so a reconnect reopens it instead of
    # resetting to Connect.
    session, eval_state, conv_state, migration_state = _populated_states()
    session.set_active_view("full_load")
    snapshot = capture_session_snapshot(
        "s1", session, eval_state, conv_state, migration_state
    )
    assert snapshot.active_view == "full_load"

    s2 = SessionConnectionState()
    m2 = DataMigrationState()
    m2.bind_session(s2)
    apply_session_snapshot(snapshot, s2, EvaluationState(), SchemaConversionState(), m2)
    assert s2.active_view == "full_load"


def test_signature_changes_when_active_view_or_stack_changes() -> None:
    from dsql_migrator.ui.session_persistence import session_signature

    session, eval_state, conv_state, migration_state = _populated_states()
    migration_state.bind_session(session)
    base = session_signature(session, eval_state, conv_state, migration_state)

    session.set_active_view("full_load")
    after_view = session_signature(session, eval_state, conv_state, migration_state)
    assert after_view != base  # a view change must trigger a re-save

    migration_state.set_cdc_stack_name("mysql-dsql-cdc-orders")
    after_stack = session_signature(session, eval_state, conv_state, migration_state)
    assert after_stack != after_view  # a stack-name change must trigger a re-save


def test_pre_cdc_infra_snapshot_restores_with_defaults() -> None:
    # Back-compat: a snapshot written before these fields existed restores cleanly
    # (default stack name kept, no infra inputs).
    snapshot = SessionSnapshot(session_id="s1")  # no cdc_stack_name / cdc_infra_inputs
    assert snapshot.cdc_stack_name is None
    assert snapshot.cdc_infra_inputs == {}
    s2 = SessionConnectionState()
    m2 = DataMigrationState()
    m2.bind_session(s2)
    default_name = m2.cdc_stack_name
    apply_session_snapshot(snapshot, s2, EvaluationState(), SchemaConversionState(), m2)
    assert m2.cdc_stack_name == default_name  # unchanged
    assert m2.cdc_infra_inputs() == {}


def test_migration_type_round_trips_to_session() -> None:
    # The migration type is now authoritative on the SESSION (chosen early on the
    # Migration plan step). Capturing it and applying it must land on the session,
    # not only on the (read-through) DataMigrationState.
    from dsql_migrator.ui.data_migration import MigrationType

    session, eval_state, conv_state, migration_state = _populated_states()
    migration_state.bind_session(session)
    migration_state.set_migration_type(MigrationType.FULL_LOAD_AND_CDC)
    assert session.migration_type is MigrationType.FULL_LOAD_AND_CDC

    snapshot = capture_session_snapshot(
        "s1", session, eval_state, conv_state, migration_state
    )
    assert snapshot.migration_type == "full_load_and_cdc"

    s2 = SessionConnectionState()
    m2 = DataMigrationState()
    apply_session_snapshot(snapshot, s2, EvaluationState(), SchemaConversionState(), m2)
    # Authoritative on the session...
    assert s2.migration_type is MigrationType.FULL_LOAD_AND_CDC
    # ...and read-through from the bound migration_state.
    assert m2.migration_type is MigrationType.FULL_LOAD_AND_CDC


def test_old_snapshot_without_cdc_fields_restores_clean() -> None:
    # A snapshot written before CDC persistence (no cdc_* fields) must restore
    # with the CDC state unset, not raise.
    snapshot = SessionSnapshot.model_validate_json('{"session_id": "old"}')
    assert snapshot.cdc_start_gtid is None
    assert snapshot.cdc_lob_exclusions == []
    m2 = DataMigrationState()
    apply_session_snapshot(snapshot, SessionConnectionState(), EvaluationState(),
                           SchemaConversionState(), m2)
    assert m2.cdc_start_override() is None
    assert m2.lob_exclusions() == {}


def test_session_signature_changes_on_cdc_start_position() -> None:
    session, eval_state, conv_state, migration_state = _populated_states()
    sig1 = session_signature(session, eval_state, conv_state, migration_state)
    migration_state.set_cdc_start_position(gtid="x:1")
    sig2 = session_signature(session, eval_state, conv_state, migration_state)
    assert sig2 != sig1


def test_session_signature_changes_on_cdc_deploy_job() -> None:
    # Starting a CDC lifecycle op must dirty the signature so the snapshot (with
    # the deploy-job link) is persisted and survives a reconnect.
    session, eval_state, conv_state, migration_state = _populated_states()
    sig1 = session_signature(session, eval_state, conv_state, migration_state)
    migration_state.set_cdc_deploy_job_id("cdc-job-1", kind="start")
    sig2 = session_signature(session, eval_state, conv_state, migration_state)
    assert sig2 != sig1


# ---------------------------------------------------------------------------
# freshness + signature (restore guard / dirty-check)
# ---------------------------------------------------------------------------


def test_session_is_fresh_only_for_uninitialized_session() -> None:
    session = SessionConnectionState()
    eval_state = EvaluationState()
    migration_state = DataMigrationState()
    assert session_is_fresh(session, eval_state, migration_state) is True

    migration_state.job_id = "JOB1"
    assert session_is_fresh(session, eval_state, migration_state) is False


def test_session_signature_changes_on_linkage_change_not_on_noise() -> None:
    session, eval_state, conv_state, migration_state = _populated_states()
    sig1 = session_signature(session, eval_state, conv_state, migration_state)
    # Re-reading without changes yields the same signature (skip redundant save).
    sig2 = session_signature(session, eval_state, conv_state, migration_state)
    assert sig1 == sig2

    # A linkage change (new selection) changes the signature.
    migration_state.selection = TableSelection(selected_tables=["orders", "items"])
    sig3 = session_signature(session, eval_state, conv_state, migration_state)
    assert sig3 != sig1


def test_session_store_prune_keeps_newest(tmp_path) -> None:  # noqa: ANN001
    store = SqliteSessionStateStore(str(tmp_path / "sessions.sqlite"))
    for i in range(4):
        store.save(SessionSnapshot(session_id=f"s{i}"))

    deleted = store.prune(keep_most_recent=2)

    assert sorted(deleted) == ["s0", "s1"]  # oldest two pruned
    assert store.load("s2") is not None
    assert store.load("s3") is not None
    assert store.load("s0") is None


def test_validation_result_round_trips_and_flags_restored() -> None:
    # A completed validation report must survive capture->restore so a reconnect
    # reopens the result page (not "Re-run"), flagged restored with its finish time.
    from datetime import datetime, timezone

    from dsql_migrator.core.models import (
        TableValidationResult,
        ValidationMode,
        ValidationReport,
    )
    from dsql_migrator.ui.validation import ValidationState

    session, eval_state, conv_state, migration_state = _populated_states()
    vstate = ValidationState()
    report = ValidationReport.build(
        mode=ValidationMode.ROW_COUNT,
        items=[
            TableValidationResult(
                table="orders", source_row_count=10, target_row_count=10,
                row_count_match=True, matched=True,
            )
        ],
    )
    done_at = datetime(2026, 6, 27, 1, 2, 3, tzinfo=timezone.utc)
    vstate._result = report  # simulate a completed run
    vstate._completed_at = done_at

    snapshot = capture_session_snapshot(
        "s1", session, eval_state, conv_state, migration_state, vstate
    )
    assert snapshot.validation_report is not None
    assert snapshot.validation_completed_at == done_at

    # Fresh process: restore re-hydrates the report, flags it restored.
    v2 = ValidationState()
    apply_session_snapshot(
        snapshot, SessionConnectionState(), EvaluationState(),
        SchemaConversionState(), DataMigrationState(), v2,
    )
    assert v2.result is not None
    assert v2.restored is True
    assert v2.completed_at == done_at
    # Elapsed is not restored (a restored run has no live duration).
    assert v2.elapsed_seconds is None


def test_reconnect_reconciles_stuck_in_progress_validation_to_done() -> None:
    # Regression: if a validation is saved as IN_PROGRESS but WITH a completed report
    # (disconnect right at completion, before the DONE flip persisted), a reconnect
    # must reconcile the step to DONE. Otherwise the shell shows a stuck "In progress"
    # badge over a completed report with a permanently-locked "Re-run validation".
    from datetime import datetime, timezone

    from dsql_migrator.core.models import (
        TableValidationResult,
        ValidationMode,
        ValidationReport,
    )
    from dsql_migrator.ui.validation import ValidationState
    from dsql_migrator.ui.workflow import get_status

    session, eval_state, conv_state, migration_state = _populated_states()
    session.set_workflow(  # the stuck state: IN_PROGRESS ...
        with_status(session.workflow, WorkflowStep.VALIDATION, StepStatus.IN_PROGRESS)
    )
    vstate = ValidationState()
    vstate._result = ValidationReport.build(  # ... but a completed report exists
        mode=ValidationMode.ROW_COUNT,
        items=[
            TableValidationResult(
                table="orders", source_row_count=10, target_row_count=10,
                row_count_match=True, matched=True,
            )
        ],
    )
    vstate._completed_at = datetime(2026, 7, 13, 1, 2, 3, tzinfo=timezone.utc)

    snapshot = capture_session_snapshot(
        "s1", session, eval_state, conv_state, migration_state, vstate
    )
    assert getattr(snapshot.workflow, "validation") is StepStatus.IN_PROGRESS
    assert snapshot.validation_report is not None

    s2 = SessionConnectionState()
    v2 = ValidationState()
    apply_session_snapshot(
        snapshot, s2, EvaluationState(), SchemaConversionState(),
        DataMigrationState(), v2,
    )
    # Reconciled to DONE -> Re-run enabled + the completed report shows cleanly.
    assert get_status(s2.workflow, WorkflowStep.VALIDATION) is StepStatus.DONE
    assert v2.result is not None


def test_genuine_in_progress_validation_without_report_is_not_marked_done() -> None:
    # Guard the reconcile's precondition: IN_PROGRESS with NO report (a genuinely
    # in-flight run -- clear_outputs() wiped the report at run start) must stay
    # IN_PROGRESS on restore, never flipped to DONE.
    from dsql_migrator.ui.validation import ValidationState
    from dsql_migrator.ui.workflow import get_status

    session, eval_state, conv_state, migration_state = _populated_states()
    session.set_workflow(
        with_status(session.workflow, WorkflowStep.VALIDATION, StepStatus.IN_PROGRESS)
    )
    snapshot = capture_session_snapshot(
        "s1", session, eval_state, conv_state, migration_state, ValidationState()
    )
    assert snapshot.validation_report is None
    s2 = SessionConnectionState()
    apply_session_snapshot(
        snapshot, s2, EvaluationState(), SchemaConversionState(),
        DataMigrationState(), ValidationState(),
    )
    assert get_status(s2.workflow, WorkflowStep.VALIDATION) is StepStatus.IN_PROGRESS


def test_reconnect_clears_a_schema_apply_left_spinning_by_a_restart() -> None:
    """A restart mid-apply must not leave the step spinning forever.

    Reported from a real session: the UI was restarted while "Applying converted DDL to
    the target..." was running, and after reconnecting the spinner never stopped. The
    apply runs IN-PROCESS and its job id is deliberately never persisted, so a restart
    kills the work AND loses the handle: the step still restores as IN_PROGRESS (which
    renders the spinner), while ``_install_poll_timer`` -- the only thing that finalizes
    the status -- returns immediately because ``job_id is None``. Nothing could ever
    clear it, and the Apply controls stayed locked behind it.

    Reconciled to FAILED rather than DONE: unlike Validation there is no restored report
    proving completion, and the run demonstrably did NOT finish. FAILED is honest and
    re-enables Apply; the apply is idempotent per object, so re-running finishes the
    remainder.
    """
    from dsql_migrator.ui.workflow import get_status

    session, eval_state, conv_state, migration_state = _populated_states()
    session.set_workflow(
        with_status(
            session.workflow, WorkflowStep.SCHEMA_CONVERSION, StepStatus.IN_PROGRESS
        )
    )
    snapshot = capture_session_snapshot(
        "s1", session, eval_state, conv_state, migration_state
    )
    assert getattr(snapshot.workflow, "schema_conversion") is StepStatus.IN_PROGRESS

    s2 = SessionConnectionState()
    c2 = SchemaConversionState()
    assert c2.job_id is None  # a fresh process has no handle on the dead job

    apply_session_snapshot(
        snapshot, s2, EvaluationState(), c2, DataMigrationState(), None
    )

    assert (
        get_status(s2.workflow, WorkflowStep.SCHEMA_CONVERSION) is StepStatus.FAILED
    )
    # The user is told what happened, that already-created objects are on the target,
    # and that re-running with "Skip if exists" is the safe way to finish.
    assert c2.error is not None
    assert "restarted" in c2.error
    assert "Skip if exists" in c2.error


def test_a_live_schema_apply_is_not_reconciled_away() -> None:
    # Guard the precondition: when a real apply job IS in flight (job_id present, e.g.
    # a same-process reconnect), the step must stay IN_PROGRESS so the spinner and the
    # poll timer keep tracking it -- the reconcile must key off the LOST handle, not
    # merely off the IN_PROGRESS status.
    from dsql_migrator.ui.workflow import get_status

    session, eval_state, conv_state, migration_state = _populated_states()
    session.set_workflow(
        with_status(
            session.workflow, WorkflowStep.SCHEMA_CONVERSION, StepStatus.IN_PROGRESS
        )
    )
    snapshot = capture_session_snapshot(
        "s1", session, eval_state, conv_state, migration_state
    )

    s2 = SessionConnectionState()
    c2 = SchemaConversionState()
    c2.job_id = "apply-job-still-running"

    apply_session_snapshot(
        snapshot, s2, EvaluationState(), c2, DataMigrationState(), None
    )

    assert (
        get_status(s2.workflow, WorkflowStep.SCHEMA_CONVERSION)
        is StepStatus.IN_PROGRESS
    )
    assert c2.error is None


def test_validation_signature_changes_when_result_recorded() -> None:
    from dsql_migrator.core.models import (
        TableValidationResult,
        ValidationMode,
        ValidationReport,
    )
    from dsql_migrator.ui.validation import ValidationState

    session, eval_state, conv_state, migration_state = _populated_states()
    vstate = ValidationState()
    sig_before = session_signature(
        session, eval_state, conv_state, migration_state, vstate
    )
    vstate._result = ValidationReport.build(
        mode=ValidationMode.ROW_COUNT,
        items=[
            TableValidationResult(
                table="orders", source_row_count=1, target_row_count=1,
                row_count_match=True, matched=True,
            )
        ],
    )
    sig_after = session_signature(
        session, eval_state, conv_state, migration_state, vstate
    )
    assert sig_before != sig_after  # recording a result triggers a save


def test_pre_upgrade_snapshot_bare_names_are_qualified_on_restore() -> None:
    """A snapshot written before single-DB mode qualified must still restore.

    Old snapshots hold BARE names (``orders``) because that is what single-database mode
    produced -- which is also why those tables landed in the target's ``public`` schema.
    Restoring them unchanged would resolve the selection against nothing
    (``TableSelectionError``), orphan the per-object conversion edits, and leave the
    Validation report naming tables that no longer exist. They are brought to the current
    qualified vintage instead, so the session simply continues.
    """
    from dsql_migrator.core.models import (
        ColumnDef, ForeignKeyDef, SourceInventory, TableDef, ViewDef,
    )
    from dsql_migrator.core.table_selection import TableSelection
    from dsql_migrator.ui.session_persistence import _qualify_restored_table_names

    snapshot = SessionSnapshot(session_id="s1")
    snapshot.source_database = "ecommerce"
    snapshot.inventory = SourceInventory(
        tables=[
            TableDef(
                name="orders",
                columns=[ColumnDef(name="id", mysql_type="int", nullable=False)],
                primary_key=["id"],
                foreign_keys=[
                    ForeignKeyDef(
                        name="fk_orders_users", columns=["user_id"],
                        referenced_table="users", referenced_columns=["id"],
                    )
                ],
            ),
        ],
        views=[ViewDef(name="v_orders", definition="SELECT 1")],
    )
    snapshot.migration_selection = TableSelection(selected_tables=["orders"])
    snapshot.edited_target_ddls = {"orders": 'CREATE TABLE "orders" (id INT)'}

    _qualify_restored_table_names(snapshot)

    assert [t.name for t in snapshot.inventory.tables] == ["ecommerce.orders"]
    assert [v.name for v in snapshot.inventory.views] == ["ecommerce.v_orders"]
    # The FK parent moves with the child, or it resolves via the target's search_path.
    assert snapshot.inventory.tables[0].foreign_keys[0].referenced_table == (
        "ecommerce.users"
    )
    assert snapshot.migration_selection.selected_tables == ["ecommerce.orders"]
    assert list(snapshot.edited_target_ddls) == ["ecommerce.orders"]


def test_already_qualified_or_databaseless_snapshots_are_left_untouched() -> None:
    # A cluster-wide snapshot (already qualified) and one written by the current build
    # must not be double-prefixed; and with no source database recorded there is nothing
    # to qualify WITH, so it is a no-op.
    from dsql_migrator.core.models import ColumnDef, SourceInventory, TableDef
    from dsql_migrator.core.table_selection import TableSelection
    from dsql_migrator.ui.session_persistence import _qualify_restored_table_names

    def _snapshot(database, table_name):
        s = SessionSnapshot(session_id="s1")
        s.source_database = database
        s.inventory = SourceInventory(
            tables=[TableDef(
                name=table_name,
                columns=[ColumnDef(name="id", mysql_type="int", nullable=False)],
                primary_key=["id"],
            )]
        )
        s.migration_selection = TableSelection(selected_tables=[table_name])
        return s

    already = _snapshot("ecommerce", "ecommerce.orders")
    _qualify_restored_table_names(already)
    assert already.inventory.tables[0].name == "ecommerce.orders"   # not doubled
    assert already.migration_selection.selected_tables == ["ecommerce.orders"]

    cluster_wide = _snapshot(None, "shop.orders")
    _qualify_restored_table_names(cluster_wide)
    assert cluster_wide.inventory.tables[0].name == "shop.orders"

    no_database = _snapshot(None, "orders")
    _qualify_restored_table_names(no_database)
    assert no_database.inventory.tables[0].name == "orders"          # nothing to add


# ---------------------------------------------------------------------------
# Dirty-check coverage of the Schema-Conversion edits
# ---------------------------------------------------------------------------


def test_session_signature_changes_when_an_edited_ddl_is_stored() -> None:
    """The persist dirty-check must see an edit-only change.

    ``capture_session_snapshot`` records ``edited_target_ddls``, but the signature used
    to omit it, so ``_persist_session`` skipped the write and the edit was lost on a task
    replacement. The per-table PK-strategy picker stores its answer ONLY here (and the
    cut-over "Sync identity sequences" gate is derived from it), so choosing a
    server-generated IDENTITY key silently reverted.
    """
    session, eval_state, conv_state, migration_state = _populated_states()

    before = session_signature(session, eval_state, conv_state, migration_state)
    conv_state.set_edited_target_ddl(
        "migration_demo.customers",
        'CREATE TABLE "migration_demo"."customers" ('
        '"id" bigint GENERATED BY DEFAULT AS IDENTITY PRIMARY KEY)',
    )
    after = session_signature(session, eval_state, conv_state, migration_state)

    assert after != before


def test_session_signature_changes_when_an_edited_ddl_is_rewritten() -> None:
    # Same table, different DDL (e.g. switching PK strategy again): the key set is
    # unchanged, so only the content term can catch it.
    session, eval_state, conv_state, migration_state = _populated_states()
    conv_state.set_edited_target_ddl("migration_demo.orders", "CREATE TABLE a (x int)")

    before = session_signature(session, eval_state, conv_state, migration_state)
    conv_state.set_edited_target_ddl("migration_demo.orders", "CREATE TABLE a (y int)")
    after = session_signature(session, eval_state, conv_state, migration_state)

    assert after != before


def test_session_signature_changes_when_preserve_foreign_keys_is_turned_off() -> None:
    # Stripping FKs is a deliberate, hard-to-notice-if-lost choice: restoring it as True
    # would re-offer foreign keys the operator chose to drop.
    session, eval_state, conv_state, migration_state = _populated_states()

    before = session_signature(session, eval_state, conv_state, migration_state)
    conv_state.preserve_foreign_keys = False
    after = session_signature(session, eval_state, conv_state, migration_state)

    assert after != before


def test_session_signature_changes_when_ticked_nodes_change() -> None:
    session, eval_state, conv_state, migration_state = _populated_states()

    before = session_signature(session, eval_state, conv_state, migration_state)
    conv_state.ticked_node_ids = ["table:orders"]
    after = session_signature(session, eval_state, conv_state, migration_state)

    assert after != before


def test_session_signature_is_stable_across_repeated_calls() -> None:
    # The new terms must not make every poll look dirty (the signature exists so a large
    # inventory is not re-serialized on every refresh). ``hash`` of a frozenset of the
    # same (key, ddl) pairs is stable within a process.
    session, eval_state, conv_state, migration_state = _populated_states()

    first = session_signature(session, eval_state, conv_state, migration_state)
    second = session_signature(session, eval_state, conv_state, migration_state)

    assert first == second


def test_restored_snapshot_still_gates_the_cutover_actions() -> None:
    """A restore must keep the cut-over FK / identity actions visible.

    The two gates count re-converted schema output, so if a restore dropped the
    inventory or the conversion edits the actions would silently vanish on the screen
    that decides whether referential integrity is enforced. Nothing covered this before,
    which is why such a regression would have shipped green.
    """
    from types import SimpleNamespace

    from dsql_migrator.core.models import ForeignKeyDef
    from dsql_migrator.core.session_state_store import SessionSnapshot
    from dsql_migrator.ui.validation import (
        _cutover_gate_inputs_missing,
        _cutover_pending_foreign_keys,
    )

    session, eval_state, conv_state, migration_state = _populated_states()
    # A real foreign key, so the count under test is NON-zero -- otherwise the
    # comparison below would pass on 0 == 0 and prove nothing.
    inventory = _inventory()
    inventory.tables.append(
        TableDef(
            name="order_items",
            columns=[
                ColumnDef(name="id", mysql_type="int", nullable=False),
                ColumnDef(name="order_id", mysql_type="int", nullable=False),
            ],
            primary_key=["id"],
            foreign_keys=[
                ForeignKeyDef(
                    name="fk_order_items_order",
                    columns=["order_id"],
                    referenced_table="orders",
                    referenced_columns=["id"],
                )
            ],
        )
    )
    eval_state.set_result(
        EvaluationResult(
            inventory=inventory,
            assessment=AssessmentReport.from_items([]),
            target_inventory=TargetInventory(schemas=[]),
            target_conflicts=[],
        )
    )
    baseline = _cutover_pending_foreign_keys(
        session,
        SimpleNamespace(get_or_create=lambda _sid: eval_state),
        SimpleNamespace(get=lambda _sid: conv_state),
        "S1",
    )
    assert baseline > 0, "the fixture must have a foreign key for this to mean anything"

    snapshot = capture_session_snapshot(
        "S1", session, eval_state, conv_state, migration_state
    )

    # Through the real serialization boundary, onto FRESH state objects.
    revived = SessionSnapshot.model_validate_json(snapshot.model_dump_json())
    r_session = SessionConnectionState()
    r_eval = EvaluationState()
    r_conv = SchemaConversionState()
    r_migration = DataMigrationState()
    apply_session_snapshot(revived, r_session, r_eval, r_conv, r_migration)

    stores = (
        SimpleNamespace(get_or_create=lambda _sid: r_eval),
        SimpleNamespace(get=lambda _sid: r_conv),
    )
    assert _cutover_gate_inputs_missing(stores[0], stores[1], "S1") is False
    assert _cutover_pending_foreign_keys(r_session, stores[0], stores[1], "S1") == baseline

    # And with NO restore, the same gate reports indeterminate rather than 0-as-done.
    assert _cutover_gate_inputs_missing(
        SimpleNamespace(get_or_create=lambda _sid: EvaluationState()),
        SimpleNamespace(get=lambda _sid: SchemaConversionState()),
        "S1",
    ) is True


def test_restored_session_keeps_the_source_engine_on_the_evaluation_result() -> None:
    """SWEEP-1: `EvaluationResult.source_type` exists so the exported Step-1 report is
    titled for the right engine, but the restore rebuilt the result without it -- so after
    any app restart a PostgreSQL migration's downloaded report read "MySQL to Aurora DSQL
    Compatibility Assessment", contradicting the journey header on the same screen."""
    from dsql_migrator.config import SecretValue
    from dsql_migrator.core.models import SourceConnectionConfig, SourceType

    session, eval_state, conv_state, migration_state = _populated_states()
    session.set_source(
        SourceConnectionConfig(
            source_type=SourceType.POSTGRES,
            host="pg.example.com",
            port=5432,
            database="app",
            username="mig",
        ),
        SecretValue("pw"),  # never persisted (Property 7); needed only to set the config
    )
    eval_state.set_result(
        EvaluationResult(
            inventory=_inventory(),
            assessment=AssessmentReport.from_items([]),
            target_inventory=TargetInventory(schemas=[]),
            target_conflicts=[],
            source_type=SourceType.POSTGRES,
        )
    )
    snapshot = capture_session_snapshot(
        "pg1", session, eval_state, conv_state, migration_state
    )

    restored = EvaluationState()
    apply_session_snapshot(
        snapshot,
        SessionConnectionState(),
        restored,
        SchemaConversionState(),
        DataMigrationState(),
    )
    assert restored.result is not None
    assert restored.result.source_type is SourceType.POSTGRES
    # The exported report's header names the assessed source by its address (the engine
    # version is read again by the next source test; the run time is not kept).
    assert restored.result.source_label == "pg.example.com:5432/app"
    assert restored.result.assessed_at is None

    # A MySQL snapshot (and an older one with no engine recorded) still restores MySQL.
    mysql_snapshot = capture_session_snapshot(
        "my1", *_populated_states()
    )
    restored_mysql = EvaluationState()
    apply_session_snapshot(
        mysql_snapshot,
        SessionConnectionState(),
        restored_mysql,
        SchemaConversionState(),
        DataMigrationState(),
    )
    assert restored_mysql.result is not None
    assert restored_mysql.result.source_type is SourceType.MYSQL


def test_a_report_of_another_source_keeps_its_source_across_a_restart() -> None:
    """The restore labelled the report with the LIVE coordinates saved at snapshot time:
    after the operator switched databases on Connect, a restart hid the 'describes another
    source' notice and every export named the wrong database."""
    from dsql_migrator.core.models import SourceConnectionConfig, SourceType
    from dsql_migrator.core.session_state_store import SessionSnapshot

    def _snapshot(live_database: str):
        session, eval_state, conv_state, migration_state = _populated_states()
        session.set_source(
            SourceConnectionConfig(host="db.example.com", port=3306, database=live_database),
            None,
        )
        eval_state.set_result(
            EvaluationResult(
                inventory=_inventory(),
                assessment=AssessmentReport.from_items([]),
                target_inventory=TargetInventory(schemas=[]),
                target_conflicts=[],
                source_type=SourceType.MYSQL,
                source_label="MySQL 8.0.39 at DB.example.com:3306/shop",
            )
        )
        return capture_session_snapshot("s1", session, eval_state, conv_state, migration_state)

    same = _snapshot("shop")
    # The usual case stays out of the payload, so an older build still loads it.
    assert same.evaluation_source_label is None
    assert "evaluation_source_label" not in same.model_dump_json()
    switched = _snapshot("other")
    assert switched.evaluation_source_label == "MySQL 8.0.39 at DB.example.com:3306/shop"
    round_tripped = SessionSnapshot.model_validate_json(switched.model_dump_json())
    restored = EvaluationState()
    apply_session_snapshot(
        round_tripped,
        SessionConnectionState(),
        restored,
        SchemaConversionState(),
        DataMigrationState(),
    )
    assert restored.result is not None
    assert restored.result.source_label == "MySQL 8.0.39 at DB.example.com:3306/shop"


def test_the_dlq_read_cursor_round_trips_so_a_restart_keeps_its_coverage() -> None:
    """The cursor is what stops a restart from re-bounding the quarantine window.

    It lived only in process memory, so a Fargate task replacement left the rebuilt
    controller cursor-less -- and a cursor-less first read can look back no further than
    its blind window, permanently dropping every earlier quarantine from the count a
    cut-over decision turns on.
    """
    from dsql_migrator.core.session_state_store import SessionSnapshot

    session, eval_state, conv_state, migration_state = _populated_states()
    migration_state.cdc_dlq_cursor_ms = {"/msk-connect/cdc-a": 1700000000123}
    snapshot = capture_session_snapshot(
        "s1", session, eval_state, conv_state, migration_state
    )
    assert snapshot.cdc_dlq_cursor_ms == {"/msk-connect/cdc-a": 1700000000123}

    restored = DataMigrationState()
    assert restored.cdc_dlq_cursor_ms == {}
    apply_session_snapshot(
        snapshot, SessionConnectionState(), EvaluationState(),
        SchemaConversionState(), restored,
    )
    assert restored.cdc_dlq_cursor_ms == {"/msk-connect/cdc-a": 1700000000123}

    # An older snapshot without the field restores cleanly to "no cursor".
    old = SessionSnapshot(session_id="s1")
    assert old.cdc_dlq_cursor_ms == {}
    fresh = DataMigrationState()
    apply_session_snapshot(
        old, SessionConnectionState(), EvaluationState(),
        SchemaConversionState(), fresh,
    )
    assert fresh.cdc_dlq_cursor_ms == {}


def test_the_target_catalog_provenance_round_trips() -> None:
    """The one path a Connect-side invalidation could never cover.

    A restored snapshot re-creates the pair -- a catalog from cluster A alongside a
    configured endpoint B -- with no Connect event at all, so the stamp has to be durable
    or the mismatch comes back invisible after every restart.
    """
    from dsql_migrator.core.session_state_store import SessionSnapshot
    from dsql_migrator.ui.evaluation import target_inventory_is_stale

    session, eval_state, conv_state, migration_state = _populated_states()
    original = eval_state.result
    assert original is not None
    eval_state.set_result(
        original.__class__(
            inventory=original.inventory,
            assessment=original.assessment,
            target_inventory=original.target_inventory,
            target_conflicts=list(original.target_conflicts),
            source_type=original.source_type,
            target_endpoint="a.dsql.us-east-1.on.aws",
        )
    )
    snapshot = capture_session_snapshot(
        "s1", session, eval_state, conv_state, migration_state
    )
    assert snapshot.target_inventory_endpoint == "a.dsql.us-east-1.on.aws"

    restored_eval = EvaluationState()
    apply_session_snapshot(
        snapshot, SessionConnectionState(), restored_eval,
        SchemaConversionState(), DataMigrationState(),
    )
    assert restored_eval.result is not None
    assert restored_eval.result.target_endpoint == "a.dsql.us-east-1.on.aws"

    class _Cfg:
        cluster_endpoint = "b.dsql.us-east-1.on.aws"

    # The durable mismatch is detected after the restore, with no Connect event.
    assert target_inventory_is_stale(restored_eval.result, _Cfg())

    # An older snapshot has no stamp and restores as trusted (unknown provenance).
    old = SessionSnapshot(session_id="s1")
    assert old.target_inventory_endpoint is None


def test_the_provenance_stamp_is_part_of_the_dirty_check() -> None:
    """A refresh that only re-stamps must still persist, or the restore stays stale."""
    session, eval_state, conv_state, migration_state = _populated_states()
    original = eval_state.result
    assert original is not None

    def _sig():
        return session_signature(session, eval_state, conv_state, migration_state)

    before = _sig()
    eval_state.set_result(
        original.__class__(
            inventory=original.inventory,
            assessment=original.assessment,
            target_inventory=original.target_inventory,
            target_conflicts=list(original.target_conflicts),
            source_type=original.source_type,
            target_endpoint="b.dsql.us-east-1.on.aws",
        )
    )
    assert _sig() != before, "a re-stamp alone must move the signature"


def test_the_secret_reference_survives_a_restore_so_the_auth_method_does_too() -> None:
    """The auth method is INFERRED from this reference, so losing it reverted the choice.

    It is not a credential (the password is never persisted) — and the CDC deploy/teardown
    reads it to decide whether the tool owns a secret it may delete, so a restored session
    that forgot it would judge that differently.
    """
    from dsql_migrator.core.session_state_store import SessionSnapshot

    session, eval_state, conv_state, migration_state = _populated_states()
    session.set_source_secret_id(
        "arn:aws:secretsmanager:us-east-1:1:secret:pg-src-AbCdEf"
    )
    snapshot = capture_session_snapshot(
        "s1", session, eval_state, conv_state, migration_state
    )
    assert snapshot.source_secret_id == (
        "arn:aws:secretsmanager:us-east-1:1:secret:pg-src-AbCdEf"
    )

    restored = SessionConnectionState()
    assert restored.source_secret_id is None
    apply_session_snapshot(
        snapshot, restored, EvaluationState(), SchemaConversionState(),
        DataMigrationState(),
    )
    assert restored.source_secret_id == (
        "arn:aws:secretsmanager:us-east-1:1:secret:pg-src-AbCdEf"
    )
    # Older snapshots restore cleanly to "no secret" (username/password).
    assert SessionSnapshot(session_id="s1").source_secret_id is None


def test_the_accepted_quarantine_decision_survives_a_restore() -> None:
    """Losing it reverted a completed migration to the amber issues alarm.

    And a re-run then raised FullLoadIncompleteError, flipped the step to FAILED and
    SKIPPED the identity-sequence sync that the accepted path performs.
    """
    from dsql_migrator.core.session_state_store import SessionSnapshot

    session, eval_state, conv_state, migration_state = _populated_states()
    migration_state.set_accept_quarantined_rows(True, gap=7, tables=["app.b", "app.a"])
    snapshot = capture_session_snapshot(
        "s1", session, eval_state, conv_state, migration_state
    )
    assert snapshot.full_load_quarantine_accepted is True
    assert snapshot.full_load_accepted_quarantine_rows == 7
    snapshot = SessionSnapshot.model_validate_json(snapshot.model_dump_json())

    restored = DataMigrationState()
    assert restored.accept_quarantined_rows is False
    apply_session_snapshot(
        snapshot, SessionConnectionState(), EvaluationState(),
        SchemaConversionState(), restored,
    )
    assert restored.accept_quarantined_rows is True
    assert restored.accepted_quarantine_rows == 7
    assert restored.accepted_quarantine_tables == {"app.a", "app.b"}

    old = SessionSnapshot(session_id="s1")
    assert old.full_load_quarantine_accepted is False
    assert old.full_load_accepted_quarantine_rows is None
    # A snapshot written before the tables were recorded keeps its acceptance, and one that
    # has none to record stays readable for the release before.
    migration_state.set_accept_quarantined_rows(True, gap=7)
    older = capture_session_snapshot("s1", session, eval_state, conv_state, migration_state)
    assert "full_load_accepted_quarantine_tables" not in older.model_dump()
    apply_session_snapshot(
        older, SessionConnectionState(), EvaluationState(), SchemaConversionState(), restored,
    )
    assert restored.accept_quarantined_rows is True
    assert restored.accepted_quarantine_tables is None


def test_recording_either_choice_moves_the_dirty_check() -> None:
    # Without this the newly-recorded value is never written and the restore loses it again.
    session, eval_state, conv_state, migration_state = _populated_states()

    def _sig():
        return session_signature(session, eval_state, conv_state, migration_state)

    before = _sig()
    session.set_source_secret_id("arn:aws:secretsmanager:us-east-1:1:secret:s-AbCdEf")
    after_secret = _sig()
    assert after_secret != before, "a new secret reference must move the signature"

    migration_state.set_accept_quarantined_rows(True, gap=3)
    after_gap = _sig()
    assert after_gap != after_secret, "accepting a gap must move the signature"

    migration_state.set_accept_quarantined_rows(True, gap=3, tables=["app.a"])
    assert _sig() != after_gap, "so must the tables it is for"


# ---------------------------------------------------------------------------
# P3-C10: the exclusion rules' re-editing fields
# ---------------------------------------------------------------------------


def _rules_state():
    from dsql_migrator.core.exclusion_rules import resolve_exclusion_rules
    from dsql_migrator.core.models import SourceType

    state = DataMigrationState()
    tables = [TableDef(name=n, primary_key=["id"], columns=[
        ColumnDef(name="id", mysql_type="int"), ColumnDef(name="note", mysql_type="text")])
        for n in ("shop.a", "shop.audit_1")]
    text = "exclude shop.a.note\nexclude table shop.audit_*"
    res = resolve_exclusion_rules(text, migratable=tables, source_type=SourceType.MYSQL,
                                  effective_selection=[t.name for t in tables])
    assert state.set_column_exclusions(res, text=text) is None
    state.add_pending_rule("exclude shop.a.id  # from quarantine")
    return state, text


def _snap(migration_state):
    return capture_session_snapshot("s1", SessionConnectionState(), EvaluationState(),
                                    SchemaConversionState(), migration_state)


def test_the_rules_fields_round_trip_and_default_when_absent() -> None:
    state, text = _rules_state()
    snap = _snap(state)
    assert snap.exclusion_rules_text == text
    assert snap.rule_excluded_tables == ["shop.audit_1"]
    assert snap.exclusion_pending_rules == ["exclude shop.a.id  # from quarantine"]
    restored = DataMigrationState()
    apply_session_snapshot(SessionSnapshot.model_validate_json(snap.model_dump_json()),
                           SessionConnectionState(), EvaluationState(), SchemaConversionState(),
                           restored)
    assert restored.exclusion_rules_text() == text
    assert restored.rule_excluded_tables() == {"shop.audit_1"}
    assert restored.pending_rules() == ["exclude shop.a.id  # from quarantine"]
    old = SessionSnapshot(session_id="s1", cdc_lob_exclusions=["shop.a:note"])
    assert (old.exclusion_rules_text, old.rule_excluded_tables, old.exclusion_pending_rules) == (
        None, [], [])
    fresh = DataMigrationState()
    apply_session_snapshot(old, SessionConnectionState(), EvaluationState(),
                           SchemaConversionState(), fresh)
    assert fresh.exclusion_rules_text() is None and fresh.pending_rules() == []


def test_a_save_and_a_pending_line_change_the_signature() -> None:
    session, eval_state, conv_state = SessionConnectionState(), EvaluationState(), SchemaConversionState()
    state = DataMigrationState()
    before = session_signature(session, eval_state, conv_state, state)
    state.add_pending_rule("exclude shop.a.note")
    after_pending = session_signature(session, eval_state, conv_state, state)
    assert after_pending != before
    state.restore_exclusion_rules("exclude shop.a.note", (), state.pending_rules())
    assert session_signature(session, eval_state, conv_state, state) != after_pending


def test_the_stored_format_is_unchanged_and_a_save_does_not_mark_the_ledger() -> None:
    state, _text = _rules_state()
    snap = _snap(state)
    assert snap.cdc_lob_exclusions == ["shop.a:note"]
    assert snap.overlay_ledger_in_use is False


# ---------------------------------------------------------------------------
# G1: the CDC dead-letter gate's memory survives a restart -- and an older snapshot
# without it restores as UNPROVEN, never as resolved
# ---------------------------------------------------------------------------


def _g1_report():
    from dsql_migrator.core.models import TableValidationResult, ValidationMode, ValidationReport

    return ValidationReport.build(
        mode=ValidationMode.CHECKSUM,
        items=[TableValidationResult(table="orders", source_row_count=1, target_row_count=1,
                                     row_count_match=True, checksum_match=True, matched=True)],
    )


def test_the_dead_letter_ledger_evidence_and_waiver_round_trip() -> None:
    from dsql_migrator.core.cdc import CdcConnectorError
    from dsql_migrator.core.cdc_dlq import CdcDlqReadRecord
    from dsql_migrator.core.models import CdcDlqWaiver
    from dsql_migrator.ui.validation import ValidationState

    session, eval_state, conv_state, migration_state = _populated_states()
    t = datetime(2026, 9, 1, 11, 0, tzinfo=timezone.utc)
    migration_state.fold_cdc_dlq_ledger(
        [CdcConnectorError(table="orders", message="DLQ offset=1: x", error_code="42703",
                           occurred_at=t)]
    )
    migration_state.promote_cdc_dlq_read(CdcDlqReadRecord(
        log_group="/msk-connect/s-cdc", started_at=t, ok=True, complete=True,
        history_start_ms=1700000000000,
    ))
    vstate = ValidationState()
    vstate._result = _g1_report()
    vstate._completed_at = t
    vstate._compared_run_start = t
    vstate._compared_overrides = {"orders": datetime(2026, 9, 1, 11, 5, tzinfo=timezone.utc)}
    vstate.cutover_dlq_waiver = CdcDlqWaiver(tables={"orders": 1}, read_problem="failed",
                                             waived_at=t)
    snapshot = capture_session_snapshot(
        "s1", session, eval_state, conv_state, migration_state, vstate
    )
    restored_snapshot = SessionSnapshot.model_validate_json(snapshot.model_dump_json())
    ms2, v2 = DataMigrationState(), ValidationState()
    apply_session_snapshot(
        restored_snapshot, SessionConnectionState(), EvaluationState(),
        SchemaConversionState(), ms2, v2,
    )
    entry = ms2.cdc_dlq_ledger["orders"]
    assert entry.count == 1 and entry.last_at == t and entry.kinds == ["add-column"]
    assert ms2.cdc_dlq_read_from_ms == {"/msk-connect/s-cdc": 1700000000000}
    assert ms2.cdc_dlq_last_read is None  # never persisted: a restart must read again
    assert v2.compared_run_start == t
    assert v2.compared_from("orders") == datetime(2026, 9, 1, 11, 5, tzinfo=timezone.utc)
    assert v2.cutover_dlq_waiver.tables == {"orders": 1}
    assert v2.cutover_dlq_waiver.read_problem == "failed"


def test_an_older_snapshot_restores_the_gate_as_unproven() -> None:
    """No ledger/evidence fields: the restored report's compare time is unknown, and a
    restored cursor without a coverage start leaves the history unconfirmed."""
    from datetime import timedelta

    from dsql_migrator.core.cdc_dlq import CdcDlqReadRecord
    from dsql_migrator.core.models import CdcDlqLedgerEntry
    from dsql_migrator.ui.cdc_dlq_gate import cdc_dlq_cutover_gate
    from dsql_migrator.ui.validation import ValidationState

    old = SessionSnapshot.model_validate({
        "session_id": "s1",
        "validation_report": _g1_report().model_dump(mode="json"),
        "validation_completed_at": "2026-09-01T11:40:00+00:00",
        "cdc_dlq_cursor_ms": {"/msk-connect/s-cdc": 1788260400000},  # 2026-09-01 11:00Z
    })
    assert old.cdc_dlq_ledger == {} and old.validation_compared_from == {}
    ms, v = DataMigrationState(), ValidationState()
    apply_session_snapshot(
        old, SessionConnectionState(), EvaluationState(), SchemaConversionState(), ms, v,
    )
    assert v.compared_run_start is None and v.compared_from("orders") is None
    assert ms.cdc_dlq_read_from_ms == {}
    t = datetime(2026, 9, 1, 11, 0, tzinfo=timezone.utc)
    gate = cdc_dlq_cutover_gate(
        ledger={"orders": CdcDlqLedgerEntry(count=1, last_at=t - timedelta(hours=1))},
        cdc_in_use=True, cdc_evidence=True, check_reads=True, report=v.result,
        release="clean", compared_run_start=v.compared_run_start,
        compared_overrides=v.compared_overrides, evidence_at=v.completed_at,
        log_group="/msk-connect/s-cdc",
        # The seeded controller's first read: its coverage starts at the restored cursor.
        last_read=CdcDlqReadRecord(log_group="/msk-connect/s-cdc",
                                   started_at=t + timedelta(hours=2), ok=True,
                                   complete=True, history_start_ms=1788260400000),
        history_from_ms=1788260400000, cdc_start=t - timedelta(hours=6),
    )
    assert [i.reason for i in gate.issues] == ["compare-time-unknown"]
    assert gate.read_state == "partial-history" and gate.blocks


def test_a_new_dead_letter_or_waiver_triggers_a_save_but_the_cursor_does_not() -> None:
    from dsql_migrator.core.cdc import CdcConnectorError
    from dsql_migrator.core.cdc_dlq import CdcDlqReadRecord
    from dsql_migrator.core.models import CdcDlqWaiver
    from dsql_migrator.ui.validation import ValidationState

    session, eval_state, conv_state, ms = _populated_states()
    vstate = ValidationState()
    vstate._result = _g1_report()

    def sig():
        return session_signature(session, eval_state, conv_state, ms, vstate)

    base = sig()
    ms.cdc_dlq_cursor_ms = {"/msk-connect/s-cdc": 5}
    assert sig() == base  # the cursor moves every poll: never a save on its own
    ms.fold_cdc_dlq_ledger([CdcConnectorError(table="orders", message="DLQ offset=1: x")])
    grown = sig()
    assert grown != base
    ms.promote_cdc_dlq_read(CdcDlqReadRecord(
        log_group="/msk-connect/s-cdc", started_at=datetime.now(timezone.utc), ok=True,
        complete=True, history_start_ms=1,
    ))
    proven = sig()
    assert proven != grown
    vstate.cutover_dlq_waiver = CdcDlqWaiver(waived_at=datetime.now(timezone.utc))
    assert sig() != proven


def test_a_new_dead_letter_on_a_table_already_in_the_ledger_triggers_a_save() -> None:
    """The count, not just the table set, is in the signature: otherwise a second dead
    letter for a ledger table was never saved and a restart restored the lower count."""
    from dsql_migrator.core.cdc import CdcConnectorError

    session, eval_state, conv_state, ms = _populated_states()

    def sig():
        return session_signature(session, eval_state, conv_state, ms, None)

    ms.fold_cdc_dlq_ledger([CdcConnectorError(table="orders", message="DLQ offset=1: x")])
    one = sig()
    ms.fold_cdc_dlq_ledger([CdcConnectorError(table="orders", message="DLQ offset=2: x")])
    assert ms.cdc_dlq_ledger["orders"].count == 2
    assert sig() != one


# ---------------------------------------------------------------------------
# G2: the REPLICA IDENTITY findings, the deployed re-key map and the waiver survive a restart
# ---------------------------------------------------------------------------


def _g2_finding(**kw):
    from dsql_migrator.core.models import CdcReplicaIdentityFinding

    base = dict(
        key_columns=["tenant_id", "id"], primary_key=["id"], identity="d",
        first_weak_at=datetime(2026, 9, 1, 11, 0, tzinfo=timezone.utc),
        weak_partitions=2, weak_partition_names=["app.t_p1", "app.t_p2"],
    )
    base.update(kw)
    return CdcReplicaIdentityFinding(**base)


def test_replica_identity_findings_map_and_waiver_round_trip() -> None:
    from dsql_migrator.core.models import CdcReplicaIdentityWaiver
    from dsql_migrator.ui.validation import ValidationState

    session, eval_state, conv_state, ms = _populated_states()
    fixed = datetime(2026, 9, 1, 12, 0, tzinfo=timezone.utc)
    ms.cdc_replica_identity_findings = {
        "app.t": _g2_finding(restored_at=fixed, restored_by="full"),
        "app.u": _g2_finding(),
    }
    ms.cdc_deployed_message_key_columns = {"app.t": ["tenant_id", "id"], "app.u": ["tenant_id", "id"]}
    ms.cdc_replica_identity_last_probe = object()  # transient: never persisted
    vstate = ValidationState()
    vstate._result = _g1_report()
    vstate._completed_at = fixed
    vstate.cutover_replica_identity_waiver = CdcReplicaIdentityWaiver(
        tables={"app.t": fixed}, waived_at=fixed
    )
    snapshot = capture_session_snapshot("s1", session, eval_state, conv_state, ms, vstate)
    restored = SessionSnapshot.model_validate_json(snapshot.model_dump_json())
    ms2, v2 = DataMigrationState(), ValidationState()
    apply_session_snapshot(
        restored, SessionConnectionState(), EvaluationState(), SchemaConversionState(), ms2, v2,
    )
    assert ms2.cdc_replica_identity_findings == ms.cdc_replica_identity_findings
    assert ms2.cdc_replica_identity_findings["app.t"].restored_at == fixed
    assert ms2.cdc_replica_identity_findings["app.u"].weak_partition_names == ["app.t_p1", "app.t_p2"]
    assert ms2.cdc_deployed_message_key_columns == ms.cdc_deployed_message_key_columns
    assert ms2.cdc_replica_identity_last_probe is None
    assert v2.cutover_replica_identity_waiver.tables == {"app.t": fixed}


def test_an_older_snapshot_restores_no_findings_and_an_unknown_map() -> None:
    from dsql_migrator.ui.validation import ValidationState

    old = SessionSnapshot.model_validate({
        "session_id": "s1",
        "validation_report": _g1_report().model_dump(mode="json"),
        "validation_completed_at": "2026-09-01T11:40:00+00:00",
    })
    assert old.cdc_replica_identity_findings == {}
    assert old.cdc_deployed_message_key_columns is None
    assert old.validation_cdc_replica_identity_waiver is None
    ms, v = DataMigrationState(), ValidationState()
    apply_session_snapshot(
        old, SessionConnectionState(), EvaluationState(), SchemaConversionState(), ms, v,
    )
    assert ms.cdc_replica_identity_findings == {} and ms.cdc_deployed_message_key_columns is None
    assert v.cutover_replica_identity_waiver is None


def test_a_restore_never_de_scopes_an_open_finding(monkeypatch) -> None:
    """The restored map lacks the finding's table; the setter would close it as
    not-rekeyed and log -- a restore must do neither (direct assignment)."""
    import dsql_migrator.core.activity_log as act

    lines: list = []
    monkeypatch.setattr(act, "log_activity", lambda *a, **k: lines.append(a))
    session, eval_state, conv_state, ms = _populated_states()
    ms.cdc_replica_identity_findings = {"app.t": _g2_finding()}
    ms.cdc_deployed_message_key_columns = {}
    ms.cdc_stack_name = "dsql-cdc-other"
    snapshot = capture_session_snapshot("s1", session, eval_state, conv_state, ms)
    ms2 = DataMigrationState()
    apply_session_snapshot(
        SessionSnapshot.model_validate_json(snapshot.model_dump_json()),
        SessionConnectionState(), EvaluationState(), SchemaConversionState(), ms2,
    )
    assert ms2.cdc_replica_identity_findings["app.t"].restored_at is None
    # Restored AFTER the stack name (a name change resets the map), so it survives.
    assert ms2.cdc_stack_name == "dsql-cdc-other"
    assert ms2.cdc_deployed_message_key_columns == {}
    assert lines == []


def test_the_signature_changes_on_open_restore_and_de_scope_but_not_on_a_silent_reread() -> None:
    from dsql_migrator.core.models import CdcReplicaIdentityWaiver
    from dsql_migrator.ui.validation import ValidationState

    session, eval_state, conv_state, ms = _populated_states()
    vstate = ValidationState()
    vstate._result = _g1_report()

    def sig():
        return session_signature(session, eval_state, conv_state, ms, vstate)

    base = sig()
    ms.cdc_replica_identity_last_probe = object()  # a read that changed nothing
    assert sig() == base
    ms.cdc_replica_identity_findings = {"app.t": _g2_finding()}
    opened = sig()
    assert opened != base
    ms.cdc_replica_identity_findings = {"app.t": _g2_finding()}  # identical re-read
    assert sig() == opened
    fixed = datetime(2026, 9, 1, 12, 0, tzinfo=timezone.utc)
    ms.cdc_replica_identity_findings = {"app.t": _g2_finding(restored_at=fixed, restored_by="full")}
    restored = sig()
    assert restored != opened
    ms.cdc_deployed_message_key_columns = {"app.t": ["tenant_id", "id"]}
    mapped = sig()
    assert mapped != restored
    ms.cdc_deployed_message_key_columns = {}
    assert sig() != mapped
    descoped = sig()
    vstate.cutover_replica_identity_waiver = CdcReplicaIdentityWaiver(
        tables={"app.t": fixed}, waived_at=fixed
    )
    assert sig() != descoped


# ---------------------------------------------------------------------------
# G4: the source-schema findings, digests, Fix-added columns and the waiver survive a restart
# ---------------------------------------------------------------------------


def _g4_finding(**kw):
    from dsql_migrator.core.models import CdcCatalogDriftChange, CdcCatalogDriftFinding

    base = dict(
        kinds=["drop-column", "add-column"],
        changes=[CdcCatalogDriftChange(kind="drop-column", column="notes", before="text"),
                 CdcCatalogDriftChange(kind="add-column", column="x", after="int")],
        more_changes=3, fixable=False,
        first_seen_at=datetime(2026, 9, 1, 11, 0, tzinfo=timezone.utc),
    )
    base.update(kw)
    return CdcCatalogDriftFinding(**base)


def test_source_schema_findings_digests_added_columns_and_waiver_round_trip() -> None:
    from dsql_migrator.core.models import CdcCatalogDriftWaiver
    from dsql_migrator.ui.validation import ValidationState

    session, eval_state, conv_state, ms = _populated_states()
    fixed = datetime(2026, 9, 1, 12, 0, tzinfo=timezone.utc)
    ms.cdc_catalog_drift_findings = {
        "app.t": _g4_finding(resolved_at=fixed, resolved_by="rebaselined"),
        "app.u": _g4_finding(),
    }
    ms.cdc_catalog_drift_digests = {"app.t": "0123456789abcdef", "app.u": "fedcba9876543210"}
    ms.record_cdc_target_added_columns("app.u", {"x": "int"})
    ms.cdc_catalog_drift_last_probe = object()  # transient: never persisted
    vstate = ValidationState()
    vstate._result = _g1_report()
    vstate._completed_at = fixed
    vstate.cutover_catalog_drift_waiver = CdcCatalogDriftWaiver(
        tables={"app.t": fixed}, waived_at=fixed
    )
    snapshot = capture_session_snapshot("s1", session, eval_state, conv_state, ms, vstate)
    restored = SessionSnapshot.model_validate_json(snapshot.model_dump_json())
    ms2, v2 = DataMigrationState(), ValidationState()
    apply_session_snapshot(
        restored, SessionConnectionState(), EvaluationState(), SchemaConversionState(), ms2, v2,
    )
    assert ms2.cdc_catalog_drift_findings == ms.cdc_catalog_drift_findings
    assert ms2.cdc_catalog_drift_findings["app.t"].resolved_by == "rebaselined"
    assert ms2.cdc_catalog_drift_findings["app.u"].changes[1].after == "int"
    assert ms2.cdc_catalog_drift_digests == ms.cdc_catalog_drift_digests
    assert ms2.cdc_target_added_columns == {"app.u": {"x": "int"}}
    assert ms2.cdc_catalog_drift_last_probe is None
    assert v2.cutover_catalog_drift_waiver.tables == {"app.t": fixed}


def test_an_older_snapshot_restores_no_source_schema_state() -> None:
    from dsql_migrator.ui.validation import ValidationState

    old = SessionSnapshot.model_validate({
        "session_id": "s1",
        "validation_report": _g1_report().model_dump(mode="json"),
        "validation_completed_at": "2026-09-01T11:40:00+00:00",
    })
    assert old.cdc_catalog_drift_findings == {} and old.cdc_catalog_drift_digests == {}
    assert old.cdc_target_added_columns == {} and old.validation_cdc_catalog_drift_waiver is None
    ms, v = DataMigrationState(), ValidationState()
    apply_session_snapshot(
        old, SessionConnectionState(), EvaluationState(), SchemaConversionState(), ms, v,
    )
    assert ms.cdc_catalog_drift_findings == {} and ms.cdc_target_added_columns == {}
    assert v.cutover_catalog_drift_waiver is None


def test_a_restore_assigns_the_source_schema_state_directly(monkeypatch) -> None:
    """No fold, no transition line, nothing closed: the open finding comes back open."""
    import dsql_migrator.core.activity_log as act

    lines: list = []
    monkeypatch.setattr(act, "log_activity", lambda *a, **k: lines.append(a))
    session, eval_state, conv_state, ms = _populated_states()
    ms.cdc_catalog_drift_findings = {"app.t": _g4_finding()}
    snapshot = capture_session_snapshot("s1", session, eval_state, conv_state, ms)
    ms2 = DataMigrationState()
    apply_session_snapshot(
        SessionSnapshot.model_validate_json(snapshot.model_dump_json()),
        SessionConnectionState(), EvaluationState(), SchemaConversionState(), ms2,
    )
    assert ms2.cdc_catalog_drift_findings["app.t"].resolved_at is None
    assert lines == []


def test_the_signature_changes_on_every_source_schema_change_but_not_a_silent_reread() -> None:
    from dsql_migrator.core.models import CdcCatalogDriftWaiver
    from dsql_migrator.ui.validation import ValidationState

    session, eval_state, conv_state, ms = _populated_states()
    vstate = ValidationState()
    vstate._result = _g1_report()

    def sig():
        return session_signature(session, eval_state, conv_state, ms, vstate)

    base = sig()
    ms.cdc_catalog_drift_last_probe = object()  # a read that changed nothing
    assert sig() == base
    ms.cdc_catalog_drift_findings = {"app.t": _g4_finding()}
    opened = sig()
    assert opened != base
    ms.cdc_catalog_drift_findings = {"app.t": _g4_finding()}  # identical re-read
    assert sig() == opened
    fixed = datetime(2026, 9, 1, 12, 0, tzinfo=timezone.utc)
    ms.cdc_catalog_drift_findings = {"app.t": _g4_finding(resolved_at=fixed, resolved_by="matched")}
    resolved = sig()
    assert resolved != opened
    ms.cdc_catalog_drift_digests = {"app.t": "0123456789abcdef"}
    seeded = sig()
    assert seeded != resolved
    ms.cdc_catalog_drift_digests = {"app.t": "fedcba9876543210"}
    rebaselined = sig()
    assert rebaselined != seeded
    ms.record_cdc_target_added_columns("app.t", {"x": "int"})
    added = sig()
    assert added != rebaselined
    vstate.cutover_catalog_drift_waiver = CdcCatalogDriftWaiver(
        tables={"app.t": fixed}, waived_at=fixed
    )
    assert sig() != added


# ---------------------------------------------------------------------------
# G5: the Manual point's start-point fingerprints and the history-missing flag
# ---------------------------------------------------------------------------

_FPS = {"app.orders": "1:2:0011aabb:0011223344556677"}


def test_the_manual_fingerprints_and_the_history_flag_round_trip() -> None:
    session, eval_state, conv_state, migration_state = _populated_states()
    migration_state.set_cdc_start_mode("manual")
    migration_state.set_cdc_start_position(
        binlog_file="mysql-bin.000200", binlog_pos=77, fingerprints=_FPS
    )
    migration_state.set_cdc_stack_name("dsql-cdc-restored")
    migration_state.note_cdc_history_missing(True)
    snapshot = capture_session_snapshot("s1", session, eval_state, conv_state, migration_state)
    assert snapshot.cdc_start_fingerprints == _FPS and snapshot.cdc_history_missing is True
    # Through the store's JSON form, as a restart would read it.
    again = SessionSnapshot.model_validate_json(snapshot.model_dump_json())
    m2 = DataMigrationState()
    apply_session_snapshot(again, SessionConnectionState(), EvaluationState(),
                           SchemaConversionState(), m2)
    assert m2.cdc_start_fingerprints() == _FPS
    assert m2.cdc_start_override().binlog_position == 77  # bound to the same point
    # Restored AFTER the stack name (whose change would clear it).
    assert m2.cdc_stack_name == "dsql-cdc-restored" and m2.cdc_history_missing is True


def test_a_snapshot_without_them_writes_no_keys_and_restores_empty() -> None:
    session, eval_state, conv_state, migration_state = _populated_states()
    snapshot = capture_session_snapshot("s1", session, eval_state, conv_state, migration_state)
    dumped = snapshot.model_dump()
    # An older build (extra="forbid") can still load it.
    assert "cdc_start_fingerprints" not in dumped and "cdc_history_missing" not in dumped
    m2 = DataMigrationState()
    m2.note_cdc_history_missing(True)
    apply_session_snapshot(SessionSnapshot.model_validate(dumped), SessionConnectionState(),
                           EvaluationState(), SchemaConversionState(), m2)
    assert m2.cdc_start_fingerprints() == {} and m2.cdc_history_missing is False


def test_session_signature_changes_on_the_fingerprints_and_the_history_flag() -> None:
    session, eval_state, conv_state, migration_state = _populated_states()
    migration_state.set_cdc_start_position(binlog_file="mysql-bin.000200", binlog_pos=77)
    sig1 = session_signature(session, eval_state, conv_state, migration_state)
    migration_state.set_cdc_start_position(
        binlog_file="mysql-bin.000200", binlog_pos=77, fingerprints=_FPS
    )
    sig2 = session_signature(session, eval_state, conv_state, migration_state)
    assert sig2 != sig1
    migration_state.note_cdc_history_missing(True)
    assert session_signature(session, eval_state, conv_state, migration_state) != sig2


# ---------------------------------------------------------------------------
# G19 review: a Manual GTID set saved by 0.1.565 or earlier is not restored
# ---------------------------------------------------------------------------

_G19_SET = "3E11FA47-71CA-11E1-9E33-C80AA9429562:1-900"


def _legacy_manual_snapshot() -> SessionSnapshot:
    """What 0.1.565 saved after Fetch (set read at 000012:777) then an edited position: the
    fetched set beside the TYPED 000010:4, never tied together (and never seeded then)."""
    session, eval_state, conv_state, migration_state = _populated_states()
    snapshot = capture_session_snapshot("s1", session, eval_state, conv_state, migration_state)
    payload = snapshot.model_dump()
    payload.update(
        cdc_start_mode="manual", cdc_start_gtid=_G19_SET,
        cdc_start_binlog_file="mysql-bin-changelog.000010", cdc_start_binlog_pos=4,
        cdc_start_fingerprints=dict(_FPS),
    )
    payload.pop("cdc_start_gtid_bound", None)  # 0.1.565 had no such field
    return SessionSnapshot.model_validate(payload)


def _restored(snapshot: SessionSnapshot) -> DataMigrationState:
    m2 = DataMigrationState()
    apply_session_snapshot(
        SessionSnapshot.model_validate_json(snapshot.model_dump_json()),
        SessionConnectionState(), EvaluationState(), SchemaConversionState(), m2,
    )
    return m2


def test_a_manual_gtid_set_saved_by_an_earlier_version_is_dropped_on_restore() -> None:
    m2 = _restored(_legacy_manual_snapshot())
    # The position and its fingerprints come back; the unbound set does not.
    assert m2._cdc_start_gtid is None
    assert (m2._cdc_start_binlog_file, m2._cdc_start_binlog_pos) == (
        "mysql-bin-changelog.000010", 4
    )
    assert m2.cdc_start_fingerprints() == _FPS
    assert m2.cdc_start_mode() == "manual"


def test_a_restored_earlier_version_point_is_refused_on_on_and_unchanged_elsewhere() -> None:
    # On gtid_mode=ON the restored point has no GTID set: refused (G1) instead of starting
    # after a set read at another position. On any other mode: by file:position as before.
    from dsql_migrator.ui.cdc_gtid_gate import GtidSourceState, mysql_gtid_start_verdict
    from dsql_migrator.ui.data_migration import _cdc_ui

    m2 = _restored(_legacy_manual_snapshot())
    seed, origin = _cdc_ui._cdc_start_seed(m2, None, SourceType.MYSQL)
    assert origin == "manual" and seed.gtid_executed is None
    for mode, kind in (("ON", "no-gtid"), ("OFF", "proceed"), ("OFF_PERMISSIVE", "proceed"),
                       ("ON_PERMISSIVE", "proceed")):
        verdict = mysql_gtid_start_verdict(
            GtidSourceState(mode=mode, within_executed=True, covers_purged=True),
            seed_gtids="", seed_gtid_mode=None, seedable=True, resumes=False,
        )
        assert verdict.kind == kind, mode


def test_a_manual_gtid_set_saved_by_this_version_round_trips() -> None:
    session, eval_state, conv_state, migration_state = _populated_states()
    migration_state.set_cdc_start_mode("manual")
    migration_state.set_cdc_start_position(
        gtid=_G19_SET, binlog_file="mysql-bin-changelog.000012", binlog_pos=777,
        fingerprints=_FPS,
    )
    snapshot = capture_session_snapshot("s1", session, eval_state, conv_state, migration_state)
    assert snapshot.cdc_start_gtid_bound is True
    m2 = _restored(snapshot)
    assert m2._cdc_start_gtid == _G19_SET and m2.cdc_start_fingerprints() == _FPS
    assert (m2._cdc_start_binlog_file, m2._cdc_start_binlog_pos) == (
        "mysql-bin-changelog.000012", 777
    )


def test_the_gtid_bound_stamp_is_written_only_with_a_set() -> None:
    # Left out of the payload while False, so a snapshot without a Manual GTID set still
    # loads on an older build (extra="forbid"), and one without the key loads here.
    session, eval_state, conv_state, migration_state = _populated_states()
    migration_state.set_cdc_start_mode("manual")
    migration_state.set_cdc_start_position(binlog_file="mysql-bin.000200", binlog_pos=77)
    snapshot = capture_session_snapshot("s1", session, eval_state, conv_state, migration_state)
    dumped = snapshot.model_dump()
    assert "cdc_start_gtid_bound" not in dumped
    m2 = DataMigrationState()
    apply_session_snapshot(SessionSnapshot.model_validate(dumped), SessionConnectionState(),
                           EvaluationState(), SchemaConversionState(), m2)
    assert m2.cdc_start_override().binlog_position == 77 and m2._cdc_start_gtid is None



def test_the_manual_start_point_is_read_through_cdc_start_entered_under_the_lock() -> None:
    """dmshared-11: the snapshot, its dirty-check signature and the manual inputs read the
    stored point through one accessor that takes the lock its writer holds."""
    import inspect
    import threading

    from dsql_migrator.ui import session_persistence
    from dsql_migrator.ui.data_migration import _cdc_ui

    state = DataMigrationState()
    state.set_cdc_start_mode("manual")
    state.set_cdc_start_position(
        gtid=_G19_SET, binlog_file="mysql-bin-changelog.000012", binlog_pos=777
    )
    entered = (_G19_SET, "mysql-bin-changelog.000012", 777)
    assert state.cdc_start_entered() == entered
    # The raw values, whatever the mode (cdc_start_override is None in Automatic).
    state.set_cdc_start_mode("auto")
    assert state.cdc_start_override() is None and state.cdc_start_entered() == entered
    # Under the lock: a read waits for a writer that holds it.
    read: list = []
    with state._lock:
        reader = threading.Thread(target=lambda: read.append(state.cdc_start_entered()))
        reader.start()
        reader.join(0.2)
        assert reader.is_alive() and not read
    reader.join(5)
    assert read == [entered]
    for module in (session_persistence, _cdc_ui):
        source = inspect.getsource(module)
        for private in ("_cdc_start_gtid", "_cdc_start_binlog_file", "_cdc_start_binlog_pos"):
            assert private not in source, (module.__name__, private)



def test_a_restart_during_an_evaluation_rerun_restores_done_with_a_notice() -> None:
    """The re-run kept the previous report; the restore made it a silent DONE that read as
    the re-run's own result."""
    from dsql_migrator.ui.workflow import get_status

    session, eval_state, conv_state, migration_state = _populated_states()
    assert eval_state.result is not None
    session.set_workflow(
        with_status(session.workflow, WorkflowStep.EVALUATION, StepStatus.IN_PROGRESS)
    )
    snapshot = capture_session_snapshot("s1", session, eval_state, conv_state, migration_state)
    s2, e2 = SessionConnectionState(), EvaluationState()
    apply_session_snapshot(snapshot, s2, e2, SchemaConversionState(), DataMigrationState())
    assert get_status(s2.workflow, WorkflowStep.EVALUATION) is StepStatus.DONE
    assert e2.run_notice is not None
    assert e2.run_notice[1] == "The re-run was interrupted by a restart"


def test_a_flush_that_times_out_names_the_unwritten_sessions(caplog) -> None:
    """The exit flush returned False and said nothing: a resumed session came back older
    with no trace of why (G86)."""
    import logging
    import threading

    gate = threading.Event()

    class _HeldS3(_FakeS3):
        def put_object(self, **kwargs):  # noqa: N803
            gate.wait(5)
            return super().put_object(**kwargs)

    store = S3SessionStateStore(
        "b", sts_client=_OWNER_STS, s3_client=_HeldS3(buckets=("b",)), background=True
    )
    store.save(SessionSnapshot(session_id="s9", generated_node_ids=["table:a"]))
    with caplog.at_level(logging.WARNING, logger="dsql_migrator.core.session_state_store"):
        assert store.flush(timeout=0.05) is False
    assert "s9" in caplog.text and "not uploaded" in caplog.text
    gate.set()
    assert store.flush(timeout=5)


def test_an_emptied_object_selection_stays_empty_after_a_restart() -> None:
    """Schema Conversion selects everything when nobody has chosen yet, so a restart must
    tell a selection the user emptied from one never made."""
    from dsql_migrator.ui.session_persistence import _conversion_edit_sig

    def _fresh():
        return (
            SessionConnectionState(), EvaluationState(), SchemaConversionState(),
            DataMigrationState(),
        )

    session, ev, conv, mig = _fresh()
    untouched = capture_session_snapshot("s1", session, ev, conv, mig)
    before = _conversion_edit_sig(conv)
    conv.selection_touched = True
    assert _conversion_edit_sig(conv) != before  # or the change would not be saved
    emptied = capture_session_snapshot("s1", session, ev, conv, mig)
    assert (untouched.ticked_node_ids, emptied.ticked_node_ids) == (None, [])
    for snapshot, touched in ((untouched, False), (emptied, True)):
        s2, e2, c2, m2 = _fresh()
        apply_session_snapshot(snapshot, s2, e2, c2, m2)
        assert (c2.ticked_node_ids, c2.selection_touched) == ([], touched)
    # The selection the screen makes by itself is not one the user made: restored as theirs,
    # the header's Apply would be open and the list would not follow the source any more.
    conv = SchemaConversionState()
    conv.ticked_node_ids = ["table:orders", "table:users"]
    assert conv.chosen_node_ids is None and _conversion_edit_sig(conv) == before
    assert capture_session_snapshot("s1", session, ev, conv, mig).ticked_node_ids is None
    conv.generated_node_ids = ["table:orders", "table:users"]  # they chose Generate
    generated = capture_session_snapshot("s1", session, ev, conv, mig)
    s4, e4, c4, m4 = _fresh()
    apply_session_snapshot(generated, s4, e4, c4, m4)
    assert c4.chosen_node_ids == c4.generated_node_ids == ["table:orders", "table:users"]
    # A session saved with generated DDL by an earlier version has no selection of its own.
    older = untouched.model_copy(update={"generated_node_ids": ["table:orders"]})
    s3, e3, c3, m3 = _fresh()
    apply_session_snapshot(older, s3, e3, c3, m3)
    assert c3.selection_touched is True
