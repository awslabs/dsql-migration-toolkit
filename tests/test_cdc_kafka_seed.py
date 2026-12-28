# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Unit tests for the in-process CDC Kafka-I/O seed module
(:mod:`dsql_migrator.core.cdc_kafka_seed`, the "External" SeedMode path).

kafka-python / the MSK IAM signer are an OPTIONAL extra and are NOT installed in
the test venv, so these tests inject FAKE admin/consumer/producer factories (the
module's test seams) and never touch a real Kafka. The pure decisions
(plan_topics, offset record, no-clobber) live in cdc_kafka_prep and are tested
there; here we assert the I/O shells and the seed orchestration behave like the
Lambda's seeder._seed.
"""

from __future__ import annotations

import json
import sys
import types
from datetime import datetime, timezone

import pytest

from dsql_migrator.core import cdc_kafka_seed
from dsql_migrator.core.cdc_kafka_prep import (
    TopicSpec,
    build_connect_offset_record,
    plan_topics,
)
from dsql_migrator.core.cdc_kafka_seed import (
    CdcSeedError,
    ensure_topics,
    seed_kafka_prep,
)
from dsql_migrator.core.models import Watermark


# --------------------------------------------------------------------------- #
# Fakes (the injected factories the module accepts as test seams)
# --------------------------------------------------------------------------- #
class _NewTopicRec:
    """What FakeAdmin records per create_topics call (mirrors kafka.admin.NewTopic)."""

    def __init__(self, name, num_partitions, replication_factor, topic_configs=None):
        self.name = name
        self.num_partitions = num_partitions
        self.replication_factor = replication_factor
        self.topic_configs = topic_configs or {}


class _FakeAdmin:
    def __init__(self, recorder, **kw):
        self._rec = recorder
        recorder.admin_kwargs = kw

    def _paused(self):
        # MSK Serverless throttles CreateTopics; kafka-python then fails the next request.
        if self._rec.pauses > 0:
            self._rec.pauses -= 1
            raise _NodeNotReady("Node paused: {'throttle'}")

    def list_topics(self):
        self._paused()
        return sorted(self._rec.listed_topics)

    def create_topics(self, topics):
        self._paused()
        self._rec.create_calls += 1
        self._rec.pauses = self._rec.pauses_per_create
        for t in topics:
            if t.name in self._rec.existing_topics:
                raise self._rec.already_exists_exc()
            if t.name in self._rec.invalid_topics:
                # What kafka-python 3.0.10's create_topics raises for errno 17: the error
                # class of the first failing topic, with the request and response in it.
                raise _InvalidTopic(
                    f"Request 'CreateTopicsRequest({t.name})' failed with response "
                    "'CreateTopicsResponse(error_code=17)'."
                )
            self._rec.created.append((t.name, t.num_partitions, t.topic_configs))

    def close(self):
        self._rec.admin_closed = True


class _FakeMsg:
    def __init__(self, key: str, value: str):
        self.key = key.encode()
        self.value = value.encode()


class _FakeTP:
    def __init__(self, topic, partition):
        self.topic = topic
        self.partition = partition

    def __hash__(self):
        return hash((self.topic, self.partition))

    def __eq__(self, other):
        return (self.topic, self.partition) == (other.topic, other.partition)


class _FakeConsumer:
    def __init__(self, recorder, **kw):
        self._rec = recorder
        self._assigned = []
        self._polled = False

    def partitions_for_topic(self, topic):
        return set(self._rec.topic_partitions)

    def assign(self, tps):
        self._assigned = list(tps)

    def seek_to_beginning(self, *tps):
        pass

    def end_offsets(self, tps):
        return {tp: len(self._rec.existing_records) for tp in tps}

    def poll(self, timeout_ms=0):
        if self._polled or not self._rec.existing_records:
            return {}
        self._polled = True
        return {self._assigned[0]: list(self._rec.existing_records)}

    def position(self, tp):
        return len(self._rec.existing_records)

    def close(self):
        self._rec.consumer_closed = True


class _FakeFuture:
    def __init__(self, recorder):
        self._rec = recorder

    def get(self, timeout=None):
        self._rec.future_awaited = True
        if self._rec.send_raises is not None:
            raise self._rec.send_raises("simulated broker produce failure")
        return object()


class _FakeProducer:
    def __init__(self, recorder, key_serializer=None, value_serializer=None, **kw):
        self._rec = recorder
        recorder.producer_kwargs = kw

    def send(self, topic, key=None, value=None):
        self._rec.produced.append((topic, key, value))
        return _FakeFuture(self._rec)

    def flush(self, timeout=None):
        pass

    def close(self):
        self._rec.producer_closed = True


class _Recorder:
    def __init__(self):
        self.created = []            # (name, partitions, configs)
        self.listed_topics = set()   # what list_topics returns
        self.create_calls = 0
        self.pauses = 0              # requests that fail as throttled from now on
        self.pauses_per_create = 0   # ... after each create_topics
        self.produced = []           # (topic, key, value)
        self.existing_topics = set()  # names that raise TopicAlreadyExistsError
        self.invalid_topics = set()  # names Kafka refuses: they raise InvalidTopicError
        self.existing_records = []   # _FakeMsg list the consumer returns
        self.topic_partitions = {0}
        self.send_raises = None
        self.future_awaited = False
        self.admin_kwargs = {}
        self.producer_kwargs = {}
        self.admin_closed = False
        self.consumer_closed = False
        self.producer_closed = False

    def already_exists_exc(self):
        return _TopicAlreadyExists()

    def admin(self, **kw):
        return _FakeAdmin(self, **kw)

    def consumer(self, **kw):
        return _FakeConsumer(self, **kw)

    def producer(self, **kw):
        return _FakeProducer(self, **kw)


class _TopicAlreadyExists(Exception):
    pass


class _NodeNotReady(Exception):
    pass


class _InvalidTopic(Exception):
    """kafka.errors.InvalidTopicError: INVALID_TOPIC_EXCEPTION, a name Kafka does not allow
    or one that differs from a topic already on the cluster only in a '.' against a '_'."""

    errno = 17


@pytest.fixture
def rec():
    return _Recorder()


@pytest.fixture(autouse=True)
def _fake_kafka(monkeypatch, rec):
    """Install a fake `kafka` package so the module's lazy _import_kafka() succeeds
    and iam_sasl_args() can build its token-provider subclass without the real deps.
    Individual tests still inject their FakeAdmin/Consumer/Producer via factories;
    this only satisfies the import + the NewTopic/TopicAlreadyExistsError/InvalidTopicError
    symbols."""
    kafka = types.ModuleType("kafka")
    kafka.KafkaAdminClient = object
    kafka.KafkaConsumer = object
    kafka.KafkaProducer = object
    kafka.TopicPartition = _FakeTP
    admin_mod = types.ModuleType("kafka.admin")
    admin_mod.NewTopic = _NewTopicRec
    errors_mod = types.ModuleType("kafka.errors")
    errors_mod.TopicAlreadyExistsError = _TopicAlreadyExists
    errors_mod.InvalidTopicError = _InvalidTopic
    errors_mod.NodeNotReadyError = _NodeNotReady
    # AbstractTokenProvider base for iam_sasl_args' subclass shim.
    net = types.ModuleType("kafka.net")
    net_sasl = types.ModuleType("kafka.net.sasl")
    net_sasl_oauth = types.ModuleType("kafka.net.sasl.oauth")

    class _AbstractTokenProvider:
        pass

    net_sasl_oauth.AbstractTokenProvider = _AbstractTokenProvider
    signer = types.ModuleType("aws_msk_iam_sasl_signer")

    class _MSKAuthTokenProvider:
        @staticmethod
        def generate_auth_token(region):
            return ("tok-" + region, 0)

    signer.MSKAuthTokenProvider = _MSKAuthTokenProvider
    for name, mod in [
        ("kafka", kafka), ("kafka.admin", admin_mod), ("kafka.errors", errors_mod),
        ("kafka.net", net), ("kafka.net.sasl", net_sasl),
        ("kafka.net.sasl.oauth", net_sasl_oauth),
        ("aws_msk_iam_sasl_signer", signer),
    ]:
        monkeypatch.setitem(sys.modules, name, mod)
    yield


def _wm(gtids="UUID:1-9"):
    return Watermark(
        binlog_file="mysql-bin.000042",
        binlog_position=15324,
        gtid_executed=gtids,
        snapshot_timestamp=datetime(2026, 6, 27, 12, 0, tzinfo=timezone.utc),
    )


# --------------------------------------------------------------------------- #
# ensure_topics
# --------------------------------------------------------------------------- #
def _specs(n: int) -> "list[TopicSpec]":
    return [TopicSpec(f"p.app.t{i}", 1, {}) for i in range(n)]


def test_ensure_topics_waits_out_the_throttle_after_each_create(rec) -> None:
    # FAILS WITHOUT THE FIX: the second create raised NodeNotReadyError, so Start CDC on the EC2
    # host (and for a PostgreSQL source) never got past the topics.
    rec.pauses_per_create = 2
    waits: "list[float]" = []
    ensure_topics("b", "us-east-1", _specs(16), admin_factory=rec.admin, sleep=waits.append)
    assert [name for name, _p, _c in rec.created] == [s.name for s in _specs(16)]
    assert rec.create_calls == 16 and waits == [0.5, 1.0] * 15


def test_ensure_topics_sends_no_request_for_a_topic_that_exists(rec) -> None:
    rec.listed_topics = {s.name for s in _specs(3)}
    ensure_topics("b", "us-east-1", _specs(4), admin_factory=rec.admin)
    assert [name for name, _p, _c in rec.created] == ["p.app.t3"] and rec.create_calls == 1


def test_ensure_topics_gives_up_on_an_endless_throttle_within_the_lambdas_bounds(rec) -> None:
    import re
    from pathlib import Path

    rec.pauses = 10**6
    waits: "list[float]" = []
    with pytest.raises(_NodeNotReady):
        ensure_topics("b", "us-east-1", _specs(1), admin_factory=rec.admin, sleep=waits.append)
    assert waits == [0.5, 1.0, 2.0, 4.0, 8.0, 8.0, 8.0] and rec.admin_closed
    seeder = Path(__file__).resolve().parents[1] / "deploy/cdc-stack/lambda/seeder.py"
    text = seeder.read_text(encoding="utf-8")
    for name in ("_THROTTLE_RETRIES", "_THROTTLE_FIRST_WAIT_S", "_THROTTLE_MAX_WAIT_S"):
        theirs = re.search(rf"^{name} = (.+)$", text, re.MULTILINE)
        assert theirs and float(theirs.group(1)) == getattr(cdc_kafka_seed, name), name


def test_ensure_topics_creates_each_spec_with_rf_minus_one(rec) -> None:
    specs = [
        TopicSpec("offsets", 1, {"cleanup.policy": "compact"}),
        TopicSpec("p.app.orders", 4, {"max.message.bytes": "4194304"}),
    ]
    ensure_topics("boot:9098", "us-east-1", specs, admin_factory=rec.admin)
    assert rec.created == [
        ("offsets", 1, {"cleanup.policy": "compact"}),
        ("p.app.orders", 4, {"max.message.bytes": "4194304"}),
    ]
    # rf=-1 is supplied by the I/O layer (not a TopicSpec field); the fake records
    # what NewTopic received — assert via a dedicated capture.
    assert rec.admin_closed


def test_ensure_topics_supplies_replication_factor_minus_one(rec) -> None:
    captured = {}

    class _Admin(_FakeAdmin):
        def create_topics(self, topics):
            captured["rf"] = topics[0].replication_factor
            super().create_topics(topics)

    ensure_topics(
        "boot:9098", "us-east-1", [TopicSpec("t", 1)],
        admin_factory=lambda **kw: _Admin(rec, **kw),
    )
    assert captured["rf"] == -1


def test_ensure_topics_swallows_already_exists(rec) -> None:
    rec.existing_topics = {"p.app.orders"}
    specs = [TopicSpec("offsets", 1), TopicSpec("p.app.orders", 4)]
    ensure_topics("boot:9098", "us-east-1", specs, admin_factory=rec.admin)
    # offsets created; the already-existing one is skipped, no raise.
    assert ("offsets", 1, {}) in rec.created
    assert all(name != "p.app.orders" for name, _p, _c in rec.created)


def test_ensure_topics_empty_is_noop(rec) -> None:
    ensure_topics("boot:9098", "us-east-1", [], admin_factory=rec.admin)
    assert rec.created == []


# The refusal, word for word: the topic, both causes, that nothing was created and the way on.
_REFUSED_TOPIC_MSG = (
    "Kafka refused to create the CDC topic dsqlcdc.app_v2.users: a topic already on the "
    "cluster differs from it only in a '.' against a '_', or Kafka does not allow the name. "
    "No connectors were created. Delete CDC infrastructure and deploy it again (its new "
    "cluster has no old topics)."
)


def test_ensure_topics_names_the_topic_kafka_refuses_and_tries_none_after_it(rec) -> None:
    """Kafka refuses a topic whose name differs from one already on the cluster only in a
    '.' against a '_' (say dsqlcdc.app.v2_users, left by an earlier Start), or a name it
    does not allow: kafka-python 3.0.10 raises the error class of the first failing topic,
    InvalidTopicError (errno 17). That is no broker warm-up, so it becomes a CdcSeedError
    naming the topic and the way on, with the Kafka error kept as its cause."""
    rec.invalid_topics = {"dsqlcdc.app_v2.users"}
    specs = [
        TopicSpec("stack-debezium-source-offsets", 1, {"cleanup.policy": "compact"}),
        TopicSpec("dsqlcdc.app.orders", 1),
        TopicSpec("dsqlcdc.app_v2.users", 1),
        TopicSpec("dsql-sink-dlq", 1),
    ]
    with pytest.raises(CdcSeedError) as excinfo:
        ensure_topics("boot:9098", "us-east-1", specs, admin_factory=rec.admin)
    assert str(excinfo.value) == _REFUSED_TOPIC_MSG
    # The topics before it are created; none after it is tried.
    assert [name for name, _p, _c in rec.created] == [
        "stack-debezium-source-offsets", "dsqlcdc.app.orders",
    ]
    assert rec.admin_closed
    assert isinstance(excinfo.value.__cause__, _InvalidTopic)
    assert excinfo.value.__cause__.errno == 17


# --------------------------------------------------------------------------- #
# seed_kafka_prep — decision matrix (mirrors seeder._seed)
# --------------------------------------------------------------------------- #
def test_seed_creates_topics_and_produces_when_watermark_present(rec) -> None:
    rec.topic_partitions = set()  # brand-new offsets topic -> no existing offset
    result = seed_kafka_prep(
        bootstrap="boot:9098", region="us-east-1",
        offset_topic="stack-debezium-source-offsets", offset_partitions=1,
        sink_topics=["dsqlcdc.app.orders"], default_partitions=8,
        sink_topic_partitions_csv=None, max_message_bytes="4194304",
        dlq_topic="dsql-sink-dlq",
        connector_name="stack-debezium-source", topic_prefix="dsqlcdc",
        watermark=_wm(),
        admin_factory=rec.admin, consumer_factory=rec.consumer,
        producer_factory=rec.producer,
    )
    assert result == "true"
    created = {name: (parts, cfg) for name, parts, cfg in rec.created}
    assert created["stack-debezium-source-offsets"] == (1, {"cleanup.policy": "compact"})
    assert created["dsqlcdc.app.orders"] == (8, {"max.message.bytes": "4194304"})
    assert created["dsql-sink-dlq"] == (1, {"max.message.bytes": "4194304"})
    # produced exactly one record, matching the canonical builder byte-for-byte.
    assert len(rec.produced) == 1
    topic, key, value = rec.produced[0]
    assert topic == "stack-debezium-source-offsets"
    exp_key, exp_value = build_connect_offset_record(
        "stack-debezium-source", "dsqlcdc", _wm()
    )
    assert (key, value) == (exp_key, exp_value)
    # idempotence MUST be off (regression guard) and the future MUST be awaited.
    assert rec.producer_kwargs.get("enable_idempotence") is False
    assert rec.future_awaited is True


def test_seed_skips_produce_when_no_watermark(rec) -> None:
    rec.topic_partitions = set()
    result = seed_kafka_prep(
        bootstrap="boot:9098", region="us-east-1",
        offset_topic="offsets", sink_topics=["dsqlcdc.app.orders"],
        default_partitions=4, max_message_bytes="4194304", dlq_topic="dsql-sink-dlq",
        connector_name="c", topic_prefix="dsqlcdc", watermark=None,
        admin_factory=rec.admin, consumer_factory=rec.consumer,
        producer_factory=rec.producer,
    )
    assert result == "skipped"
    # Topics still pre-created; nothing produced.
    assert any(name == "dsqlcdc.app.orders" for name, _p, _c in rec.created)
    assert rec.produced == []


def test_seed_skips_when_live_offset_already_advanced(rec) -> None:
    # Stage an existing offset PAST the watermark -> no-clobber skip.
    key_json, _ = build_connect_offset_record("c", "dsqlcdc", _wm())
    advanced = json.dumps(
        {"file": "mysql-bin.000099", "pos": 5, "row": 0, "server_id": 0, "event": 0}
    )
    rec.existing_records = [_FakeMsg(key_json, advanced)]
    result = seed_kafka_prep(
        bootstrap="boot:9098", region="us-east-1",
        offset_topic="offsets", sink_topics=["dsqlcdc.app.orders"],
        default_partitions=4, connector_name="c", topic_prefix="dsqlcdc",
        watermark=_wm(),
        admin_factory=rec.admin, consumer_factory=rec.consumer,
        producer_factory=rec.producer,
    )
    assert result == "skipped"
    assert rec.produced == []  # live connector not rewound
    assert rec.created  # topic ensure still ran


def test_seed_read_modify_write_preserves_live_offset_shape(rec) -> None:
    key_json, _ = build_connect_offset_record("c", "dsqlcdc", _wm())
    behind = json.dumps(
        {"file": "mysql-bin.000010", "pos": 2, "row": 0, "server_id": 7,
         "event": 0, "ts_usec": 12345}
    )
    rec.existing_records = [_FakeMsg(key_json, behind)]
    result = seed_kafka_prep(
        bootstrap="boot:9098", region="us-east-1",
        offset_topic="offsets", sink_topics=["dsqlcdc.app.orders"],
        default_partitions=4, connector_name="c", topic_prefix="dsqlcdc",
        watermark=_wm(),
        admin_factory=rec.admin, consumer_factory=rec.consumer,
        producer_factory=rec.producer,
    )
    assert result == "true"
    _topic, _key, value = rec.produced[0]
    produced = json.loads(value)
    assert produced["file"] == "mysql-bin.000042"  # overridden from watermark
    assert produced["pos"] == 15324
    assert produced["ts_usec"] == 12345  # preserved live key
    assert produced["server_id"] == 7


def test_manual_start_point_chain_through_the_external_seed(rec) -> None:
    """Manual point -> cdc_seed_watermark -> run_cdc_start (SeedMode=External) ->
    seed_kafka_prep -> the produced connect-offsets record. And the no-clobber guard still
    holds for a Manual seed: a committed offset already past it is never rewound."""
    import functools

    from dsql_migrator.core.cdc import CdcResumePoint, cdc_seed_watermark
    from dsql_migrator.core.cdc_deployer import run_cdc_start
    from tests.test_cdc_deploy_stages import (
        SINK,
        SRC,
        STACK,
        _FakeDeployer,
        _FakeHandle,
        _start_params,
    )

    now = datetime(2026, 9, 30, 12, 0, tzinfo=timezone.utc)
    seed, origin = cdc_seed_watermark(
        _wm(),  # a NEWER job watermark (mysql-bin.000042) the Manual point beats
        CdcResumePoint(binlog_file="mysql-bin.000040", binlog_position=4),
        now=now,
    )
    seed_fn = functools.partial(
        seed_kafka_prep,
        admin_factory=rec.admin, consumer_factory=rec.consumer,
        producer_factory=rec.producer,
    )

    def _start():
        run_cdc_start(
            _FakeHandle(), stack_name=STACK, params=_start_params(),
            deployer=_FakeDeployer(
                connector_states={SRC: ["CREATING", "RUNNING"], SINK: ["CREATING", "RUNNING"]}
            ),
            on_log=lambda _ts, _msg: None, sleep=lambda _s: None,
            watermark=seed, seed_origin=origin,
            connector_timeout_seconds=5.0, poll_interval_seconds=0.0,
            seed_mode="external", seed_fn=seed_fn,
        )

    rec.topic_partitions = set()  # a fresh offsets topic: nothing committed yet
    _start()
    assert len(rec.produced) == 1
    _topic, key, value = rec.produced[0]
    produced = json.loads(value)
    assert (produced["file"], produced["pos"]) == ("mysql-bin.000040", 4)
    assert "gtids" not in produced  # file:pos only
    assert (key, value) == build_connect_offset_record(SRC, "dsqlcdc", seed)

    # A committed offset already PAST the Manual point: skipped, never rewound.
    rec.produced.clear()
    rec.topic_partitions = {0}
    rec.existing_records = [
        _FakeMsg(
            key,
            json.dumps({"file": "mysql-bin.000041", "pos": 9, "row": 0,
                        "server_id": 0, "event": 0}),
        )
    ]
    _start()
    assert rec.produced == []


def test_manual_start_point_with_gtid_set_through_the_external_seed(rec) -> None:
    """G19: a Manual point's GTID set (normalized) reaches the External seeder's produced
    record -- Debezium positions by it on a gtid_mode=ON source -- and the file:pos
    no-clobber guard still refuses to rewind a committed offset past the point."""
    import functools

    from dsql_migrator.core.cdc import CdcResumePoint, cdc_seed_watermark
    from dsql_migrator.core.cdc_deployer import run_cdc_start
    from tests.test_cdc_deploy_stages import (
        SINK,
        SRC,
        STACK,
        _FakeDeployer,
        _FakeHandle,
        _start_params,
    )

    now = datetime(2026, 9, 30, 12, 0, tzinfo=timezone.utc)
    seed, origin = cdc_seed_watermark(
        None,
        CdcResumePoint(
            binlog_file="mysql-bin.000040", binlog_position=4,
            gtid_executed="U:1-9,\nV:1-3",
        ),
        now=now,
    )
    seed_fn = functools.partial(
        seed_kafka_prep,
        admin_factory=rec.admin, consumer_factory=rec.consumer,
        producer_factory=rec.producer,
    )

    def _start():
        run_cdc_start(
            _FakeHandle(), stack_name=STACK, params=_start_params(),
            deployer=_FakeDeployer(
                connector_states={SRC: ["CREATING", "RUNNING"], SINK: ["CREATING", "RUNNING"]}
            ),
            on_log=lambda _ts, _msg: None, sleep=lambda _s: None,
            watermark=seed, seed_origin=origin,
            connector_timeout_seconds=5.0, poll_interval_seconds=0.0,
            seed_mode="external", seed_fn=seed_fn,
        )

    rec.topic_partitions = set()  # a fresh offsets topic: nothing committed yet
    _start()
    assert len(rec.produced) == 1
    _topic, key, value = rec.produced[0]
    produced = json.loads(value)
    assert (produced["file"], produced["pos"]) == ("mysql-bin.000040", 4)
    assert produced["gtids"] == "U:1-9,V:1-3"
    assert (key, value) == build_connect_offset_record(SRC, "dsqlcdc", seed)

    # A committed offset already PAST the Manual point: skipped, never rewound -- the
    # no-clobber guard compares file:pos, whatever the GTID sets say.
    rec.produced.clear()
    rec.topic_partitions = {0}
    rec.existing_records = [
        _FakeMsg(
            key,
            json.dumps({"file": "mysql-bin.000041", "pos": 9, "row": 0,
                        "server_id": 0, "event": 0, "gtids": "U:1-5"}),
        )
    ]
    _start()
    assert rec.produced == []


def test_seed_partition_plan_matches_plan_topics(rec) -> None:
    # The topics ensure_topics creates must equal plan_topics() for the same inputs.
    rec.topic_partitions = set()
    seed_kafka_prep(
        bootstrap="boot:9098", region="us-east-1",
        offset_topic="offsets", offset_partitions=1,
        sink_topics=["dsqlcdc.app.hot", "dsqlcdc.app.cold"], default_partitions=1,
        sink_topic_partitions_csv="dsqlcdc.app.hot:4", max_message_bytes="4194304",
        dlq_topic="dsql-sink-dlq",
        connector_name="c", topic_prefix="dsqlcdc", watermark=None,
        admin_factory=rec.admin, consumer_factory=rec.consumer,
        producer_factory=rec.producer,
    )
    created = {name: (parts, cfg) for name, parts, cfg in rec.created}
    plan = plan_topics(
        offset_topic="offsets", offset_partitions=1,
        sink_topics=["dsqlcdc.app.hot", "dsqlcdc.app.cold"], default_partitions=1,
        partitions_map={"dsqlcdc.app.hot": 4}, max_message_bytes="4194304",
        dlq_topic="dsql-sink-dlq",
    )
    planned = {s.name: (s.partitions, s.configs) for s in plan}
    assert created == planned


# --------------------------------------------------------------------------- #
# produce — silent-gap regression guard
# --------------------------------------------------------------------------- #
def test_produce_raises_when_broker_rejects(rec) -> None:
    rec.send_raises = RuntimeError
    with pytest.raises(RuntimeError):
        cdc_kafka_seed.produce(
            "boot:9098", "us-east-1", "offsets", "k", "v",
            producer_factory=rec.producer,
        )
    assert rec.future_awaited is True  # the future WAS awaited (not swallowed)


def test_produce_sets_idempotence_off_and_acks_all(rec) -> None:
    cdc_kafka_seed.produce(
        "boot:9098", "us-east-1", "offsets", "k", "v", producer_factory=rec.producer
    )
    assert rec.producer_kwargs.get("enable_idempotence") is False
    assert rec.producer_kwargs.get("acks") == "all"
    assert rec.producer_closed is True


# --------------------------------------------------------------------------- #
# iam_sasl_args
# --------------------------------------------------------------------------- #
def test_iam_sasl_args_shape_and_token(rec) -> None:
    args = cdc_kafka_seed.iam_sasl_args("ap-northeast-2")
    assert args["security_protocol"] == "SASL_SSL"
    assert args["sasl_mechanism"] == "OAUTHBEARER"
    provider = args["sasl_oauth_token_provider"]
    assert provider.token() == "tok-ap-northeast-2"


# --------------------------------------------------------------------------- #
# Missing-extra behavior: a clear CdcSeedError, not a bare ImportError
# --------------------------------------------------------------------------- #
def _without_the_extra(monkeypatch) -> list:
    """Make the lazy kafka and signer imports fail, as without the cdc-external extra.
    Returns the names whose import was refused, one per attempt to import the client."""
    import builtins

    real_import = builtins.__import__
    refused: list = []

    def _blocked(name, *a, **k):
        if name == "kafka" or name.startswith("kafka.") or name == "aws_msk_iam_sasl_signer":
            refused.append(name)
            raise ImportError("no kafka")
        return real_import(name, *a, **k)

    for mod in [m for m in list(sys.modules) if m == "kafka" or m.startswith("kafka.")]:
        monkeypatch.delitem(sys.modules, mod, raising=False)
    monkeypatch.delitem(sys.modules, "aws_msk_iam_sasl_signer", raising=False)
    monkeypatch.setattr(builtins, "__import__", _blocked)
    return refused


def test_missing_extra_raises_cdcseederror(monkeypatch) -> None:
    # Simulate the extra not installed: make the lazy kafka import fail.
    _without_the_extra(monkeypatch)
    with pytest.raises(CdcSeedError, match="cdc-external"):
        cdc_kafka_seed.ensure_topics("boot", "us-east-1", [TopicSpec("t", 1)])


def test_the_seed_waits_for_brokers_that_are_not_ready_yet() -> None:
    """A cluster reports ACTIVE before its brokers complete a SASL/IAM handshake.

    Measured on a real us-east-2 cluster: CREATE_COMPLETE at 06:50:01, the seed's single
    30-second attempt failed at 06:51:03 with `KafkaTimeoutError: Unable to bootstrap from
    boot-...:9098`, and an IDENTICAL retry ~11 minutes later succeeded with nothing
    reconfigured. The failure aborted Start CDC, and its message named the three static
    preconditions -- so the operator spent the wait auditing subnets, security groups and IAM
    that were all already correct.
    """
    from dsql_migrator.core.cdc_kafka_seed import with_bootstrap_retry

    calls = {"n": 0}
    slept: list = []
    logs: list = []

    def work():
        calls["n"] += 1
        if calls["n"] < 5:
            raise RuntimeError("Unable to bootstrap from boot-x:9098")
        return "done"

    assert with_bootstrap_retry(
        "creating the CDC topics", work,
        bootstrap="boot-x:9098", sleep=slept.append, log=logs.append,
    ) == "done"
    assert calls["n"] == 5
    assert len(slept) == 4, slept  # one wait per failed attempt, none after success
    # The operator is told WHY the step is pausing, on the first failure rather than after
    # the whole wait -- a silent multi-minute pause reads as a hang.
    assert logs and "ACTIVE" in logs[0] and "9098" not in logs[0]
    assert "several minutes" in logs[0]
    assert "creating the CDC topics" in logs[0], "name the step that is waiting"


def test_the_seed_does_not_wait_when_the_cluster_is_already_warm() -> None:
    """Every run except the one right after a create must pay nothing for this."""
    from dsql_migrator.core.cdc_kafka_seed import with_bootstrap_retry

    slept: list = []
    logs: list = []
    assert with_bootstrap_retry(
        "creating the CDC topics", lambda: "done",
        bootstrap="boot-x:9098", sleep=slept.append, log=logs.append,
    ) == "done"
    assert slept == []
    assert logs == []


def test_the_exhausted_wait_stops_blaming_the_three_static_conditions_first() -> None:
    """After a long wait, warm-up is no longer the likely cause -- so say the path is.

    The old message led with "the app must run inside the cdc-stack VPC, be admitted on MSK
    port 9098, and hold data-plane kafka-cluster IAM" for a failure that was really a
    warm-up race, sending the operator to audit correct configuration. Now the wait absorbs
    the race, and only if it is exhausted do those conditions become the prime suspects --
    which the message states in that order, with the last error attached.
    """
    import pytest

    from dsql_migrator.core.cdc_kafka_seed import CdcSeedError, with_bootstrap_retry

    def always_fail():
        raise RuntimeError("Unable to bootstrap from boot-x:9098")

    with pytest.raises(CdcSeedError) as excinfo:
        with_bootstrap_retry(
            "creating the CDC topics", always_fail,
            bootstrap="boot-x:9098", attempts=3, sleep=lambda _s: None,
        )
    msg = str(excinfo.value)
    assert "did not accept creating the CDC topics after 3 attempts" in msg
    assert "likely cause is the path rather than warm-up" in msg
    assert "9098" in msg and "kafka-cluster" in msg
    # The app's own egress is a cause too: an app stack may have narrowed MskEgressCidr.
    assert "MskEgressCidr" in msg
    assert "Unable to bootstrap" in msg  # the underlying error is not swallowed


def test_the_retry_wraps_the_real_kafka_calls_not_a_throwaway_probe() -> None:
    """The retry must guard the WORK. A probe that closes its client guards nothing.

    This is the live failure it fixes: the old `await_kafka_bootstrap` built an admin
    client, closed it immediately, and handed a "warm" cluster to `ensure_topics`, which
    bootstrapped again from scratch with NO retry. Every kafka-python client shares one
    bootstrap path (`kafka/net/manager.py`), so a partially-warm cluster accepted the probe
    and refused the next client -- and the resulting `KafkaTimeoutError` escaped to the
    generic handler, which told the operator to audit a VPC, a security group and an IAM
    policy that were all verified correct afterwards.

    Driven behaviourally: make the FIRST topic call fail the way the live one did and assert
    the seed recovers, which a probe-only retry cannot do.
    """
    from dsql_migrator.core import cdc_kafka_seed

    attempts = {"n": 0}

    class _Admin:
        def list_topics(self):
            return []

        def create_topics(self, _new):
            attempts["n"] += 1
            if attempts["n"] < 3:
                raise RuntimeError("KafkaTimeoutError: Unable to bootstrap from boot-x:9098")

        def close(self):
            return None

    slept: list = []
    logs: list = []
    outcome = cdc_kafka_seed.seed_kafka_prep(
        bootstrap="boot-x:9098", region="us-east-1",
        offset_topic="stack-debezium-source-offsets", sink_topics=["app.t"],
        default_partitions=1, connector_name="src", topic_prefix="pfx",
        watermark=None,  # PostgreSQL shape: no binlog coords -> topics only
        admin_factory=lambda **_k: _Admin(),
        sleep=slept.append, log=logs.append,
    )
    assert outcome == "skipped"
    assert attempts["n"] >= 3, "the topic call itself must have been retried"
    assert slept, "a failing topic call must back off, not fail the Start"
    assert any("creating the CDC topics" in m for m in logs)

    # ...and structurally: the retired probe helper must not come back.
    assert not hasattr(cdc_kafka_seed, "await_kafka_bootstrap")


def test_a_refused_topic_fails_the_seed_at_once_instead_of_waiting_for_the_brokers(rec) -> None:
    """The broker wait retried the refusal like a warm-up: 24 attempts and 115 s of sleeps,
    then a message that blamed the VPC, the security group and IAM. Now one attempt, no
    sleep, no "Waiting for the MSK brokers" line, and the refusal itself -- its first line
    within the 300 characters a persisted job error keeps."""
    rec.invalid_topics = {"dsqlcdc.app_v2.users"}
    opened: list = []

    def _admin(**kw):
        opened.append(kw)
        return rec.admin(**kw)

    slept: list = []
    logs: list = []
    with pytest.raises(CdcSeedError) as excinfo:
        seed_kafka_prep(
            bootstrap="boot:9098", region="us-east-1",
            offset_topic="stack-debezium-source-offsets",
            sink_topics=["dsqlcdc.app.orders", "dsqlcdc.app_v2.users"],
            default_partitions=1, dlq_topic="dsql-sink-dlq",
            connector_name="stack-debezium-source", topic_prefix="dsqlcdc",
            watermark=_wm(),
            admin_factory=_admin, consumer_factory=rec.consumer,
            producer_factory=rec.producer,
            sleep=slept.append, log=logs.append,
        )
    assert len(opened) == 1, "one attempt: no wait makes Kafka accept the topic"
    assert slept == []
    assert not any("Waiting for the MSK brokers" in m for m in logs), logs
    assert str(excinfo.value) == _REFUSED_TOPIC_MSG
    first_line = str(excinfo.value).splitlines()[0]
    assert len(first_line) <= 300, len(first_line)
    assert rec.produced == []  # the offset seed is never reached


def test_the_broker_wait_re_raises_a_seed_error_at_once() -> None:
    """This module raises CdcSeedError only for what no wait fixes (a missing extra or
    signer, Kafka refusing a topic): the wait passes it on untouched, on the first try."""
    from dsql_migrator.core.cdc_kafka_seed import with_bootstrap_retry

    refusal = CdcSeedError("Kafka refused to create the CDC topic dsqlcdc.app_v2.users")
    calls: list = []
    slept: list = []
    logs: list = []

    def work():
        calls.append(1)
        raise refusal

    with pytest.raises(CdcSeedError) as excinfo:
        with_bootstrap_retry(
            "creating the CDC topics", work,
            bootstrap="boot-x:9098", sleep=slept.append, log=logs.append,
        )
    assert excinfo.value is refusal
    assert calls == [1]
    assert slept == [] and logs == []


def test_a_missing_extra_fails_the_seed_at_once(monkeypatch) -> None:
    """The missing-extra error is raised inside the retried step (by the lazy kafka import,
    or by the signer's); the wait no longer spends two minutes on it and then buries it
    under a message about the path."""
    refused = _without_the_extra(monkeypatch)
    slept: list = []
    logs: list = []
    with pytest.raises(CdcSeedError, match="cdc-external"):
        seed_kafka_prep(
            bootstrap="boot:9098", region="us-east-1",
            offset_topic="stack-debezium-source-offsets",
            sink_topics=["dsqlcdc.app.orders"], default_partitions=1,
            connector_name="stack-debezium-source", topic_prefix="dsqlcdc",
            watermark=None, sleep=slept.append, log=logs.append,
        )
    assert refused == ["kafka"]  # one attempt to import the client: no wait
    assert slept == [] and logs == []


# Chapter 6 says, in every language, that a topic an earlier Start CDC left on the cluster
# collides too, how Start CDC then fails on each seed path, and the way on.
_LEFTOVER_TOPIC_DOC = {
    "en": 'left by an earlier Start CDC',
    "ko": "이전 Start CDC가 남긴 토픽",
    "ja": "以前の Start CDC が残したトピック",
}


@pytest.mark.parametrize("lang", sorted(_LEFTOVER_TOPIC_DOC))
def test_the_manual_says_a_topic_left_on_the_cluster_collides_too(lang) -> None:
    from tests.test_g25_docs import _has, _page

    assert _has(lang, _page(lang, "06-limitations.md"), _LEFTOVER_TOPIC_DOC[lang])
