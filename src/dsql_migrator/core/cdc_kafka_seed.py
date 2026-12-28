# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""In-process Kafka I/O for the Lambda-free ("External") CDC seed mode.

This is the **impure** counterpart to :mod:`dsql_migrator.core.cdc_kafka_prep`
(which is pure and forbids Kafka imports). It ports the four Kafka-I/O shells the
in-VPC offset-seeder Lambda uses (``deploy/cdc-stack/lambda/seeder.py``) so the
app can, when ``SeedMode=External``, do the CDC Kafka prep itself over the MSK
IAM bootstrap **before** the MSK Connect connectors are created:

1. pre-create the compacted ``connect-offsets`` topic + the per-table data topics
   + the DLQ topic (via :func:`cdc_kafka_prep.plan_topics`);
2. seed the ``connect-offsets`` record from the Full Load watermark (via
   :func:`cdc_kafka_prep.build_connect_offset_record`), with the same no-clobber
   guard the Lambda uses (:func:`cdc_kafka_prep.offset_already_at_or_past`).

Every *decision* is delegated to the pure module; this module is Kafka I/O only.

Dependency & purity notes
-------------------------
``kafka-python`` and ``aws-msk-iam-sasl-signer-python`` are an **optional extra**
(``pip install ".[cdc-external]"``), NOT core deps, so the default (Lambda-mode)
install and container image are unchanged. Every ``kafka`` / signer import here is
therefore **lazy** (inside functions), so this module imports fine without the
extra installed — only the actual I/O calls require it. If the extra is missing,
the lazy import raises ``ImportError`` and :func:`seed_kafka_prep` converts it to a
clear, actionable error.

Reachability: MSK Serverless's bootstrap is VPC-private. This module only works
from a host inside the cdc-stack VPC that is admitted on port 9098 and whose IAM
identity carries data-plane ``kafka-cluster:*`` — i.e. the future in-VPC EC2 host.
It is wired and unit-tested here (seams injected), but the security-group / IAM /
VPC-co-location changes that let a real host reach the cluster land separately.
"""
from __future__ import annotations

import functools
import logging
import time
from typing import Any, Callable, Mapping, Optional, Sequence, TypeVar

from dsql_migrator.core.cdc_kafka_prep import (
    TopicSpec,
    build_connect_offset_record,
    offset_already_at_or_past,
    parse_partitions_map,
    plan_topics,
)
from dsql_migrator.core.watermark import Watermark

_T = TypeVar("_T")

# The seed's own progress went ONLY to the UI activity log (the injected ``log``), so a
# failure left nothing in CloudWatch: diagnosing the live warm-up failure meant querying
# security groups, subnets, DNS and IAM by hand because the app's log group had not one line
# about the seed. Mirroring every line to the module logger costs nothing and makes the next
# occurrence readable from the log group alone. Never a credential (Property 7): the messages
# here carry a bootstrap host, a step name and an exception TYPE.
_LOGGER = logging.getLogger(__name__)


def _log(log: Optional[Callable[[str], None]], message: str) -> None:
    """Send one seed message to the UI activity log AND to CloudWatch."""
    _LOGGER.info("cdc-seed: %s", message)
    if log is not None:
        log(message)


class CdcSeedError(RuntimeError):
    """Raised when the in-process CDC Kafka prep cannot complete.

    Notably raised (with an actionable message) when ``SeedMode=External`` is
    selected but the optional ``cdc-external`` dependency extra is not installed,
    and when Kafka refuses to create a CDC topic.
    """


# --------------------------------------------------------------------------- #
# IAM SASL auth (MSK Serverless, OAUTHBEARER)
# --------------------------------------------------------------------------- #
def iam_sasl_args(region: str) -> dict[str, Any]:
    """kafka-python SASL kwargs for MSK IAM via the AWS MSK IAM SASL signer.

    Ported verbatim from ``seeder.py``: the OAUTHBEARER token provider MUST
    subclass kafka-python's ``AbstractTokenProvider`` (kafka-python 3.x rejects a
    plain class). The abstract base moved across kafka-python versions
    (``kafka.net.sasl.oauth`` in 3.x, ``kafka.oauth.abstract`` in classic 2.x); we
    locate it across layouts and fall back to ``object`` so the same code works
    regardless of which kafka-python is installed.

    Lazy imports: raises :class:`CdcSeedError` if the ``cdc-external`` extra
    (kafka-python + the signer) is not installed.
    """
    try:
        from aws_msk_iam_sasl_signer import MSKAuthTokenProvider
    except ImportError as exc:  # pragma: no cover - exercised via seed_kafka_prep
        raise CdcSeedError(_MISSING_EXTRA_MSG) from exc

    base: type = object
    for module_path in ("kafka.net.sasl.oauth", "kafka.oauth.abstract", "kafka.oauth"):
        try:
            mod = __import__(module_path, fromlist=["AbstractTokenProvider"])
            base = getattr(mod, "AbstractTokenProvider")
            break
        except (ImportError, AttributeError):
            continue

    class _TokenProvider(base):  # type: ignore[misc, valid-type]
        def __init__(self) -> None:
            try:
                super().__init__()
            except TypeError:
                pass

        def token(self) -> str:
            tok, _ = MSKAuthTokenProvider.generate_auth_token(region)
            return tok

    return {
        "security_protocol": "SASL_SSL",
        "sasl_mechanism": "OAUTHBEARER",
        "sasl_oauth_token_provider": _TokenProvider(),
    }


_MISSING_EXTRA_MSG = (
    "SeedMode=External requires the optional CDC Kafka client, which is not "
    "installed. Install it with:  pip install \".[cdc-external]\"  (adds "
    "kafka-python + aws-msk-iam-sasl-signer-python). SeedMode=Lambda does not "
    "need this extra."
)


def _import_kafka():
    """Lazily import the kafka-python symbols this module needs.

    Returns ``(KafkaAdminClient, KafkaConsumer, KafkaProducer, TopicPartition,
    NewTopic, TopicAlreadyExistsError, InvalidTopicError)``. Raises
    :class:`CdcSeedError` with an actionable message when the optional extra is absent.
    """
    try:
        from kafka import (
            KafkaAdminClient,
            KafkaConsumer,
            KafkaProducer,
            TopicPartition,
        )
        from kafka.admin import NewTopic
        from kafka.errors import InvalidTopicError, TopicAlreadyExistsError
    except ImportError as exc:
        raise CdcSeedError(_MISSING_EXTRA_MSG) from exc
    return (
        KafkaAdminClient,
        KafkaConsumer,
        KafkaProducer,
        TopicPartition,
        NewTopic,
        TopicAlreadyExistsError,
        InvalidTopicError,
    )


# --------------------------------------------------------------------------- #
# Topic creation
# --------------------------------------------------------------------------- #
# MSK Serverless THROTTLES CreateTopics. kafka-python then pauses the broker connection for
# the time the response carries (a few hundred ms), and the next request on it fails at once
# with NodeNotReadyError ("Node paused: {'throttle'}") instead of waiting. The Lambda seeder
# waits it out (``_throttle_tolerant``); this path did not, so creating the topics of 14
# tables failed on the second request of all 24 broker-wait attempts, and the error blamed
# the network and IAM (seen live on the EC2 host, 2026-12-27). Same bounds as the Lambda: at
# most ~31 s per request. A test keeps the two in step.
_THROTTLE_RETRIES = 8
_THROTTLE_FIRST_WAIT_S = 0.5
_THROTTLE_MAX_WAIT_S = 8.0


def _throttle_tolerant(
    call: Callable[[], _T], paused: type[BaseException], sleep: Callable[[float], None]
) -> _T:
    """Run ``call()``; while the broker connection is ``paused``, wait and retry, bounded."""
    wait = _THROTTLE_FIRST_WAIT_S
    for _ in range(_THROTTLE_RETRIES - 1):
        try:
            return call()
        except paused:
            _LOGGER.info("cdc-seed: broker throttled the request; retrying in %.1fs", wait)
            sleep(wait)
            wait = min(wait * 2, _THROTTLE_MAX_WAIT_S)
    return call()


def ensure_topics(
    bootstrap: str,
    region: str,
    specs: Sequence[TopicSpec],
    *,
    admin_factory: Optional[Callable[..., Any]] = None,
    sleep: Optional[Callable[[float], None]] = None,
) -> None:
    """Create each topic in ``specs`` (idempotent), one by one.

    ``specs`` is the output of :func:`cdc_kafka_prep.plan_topics`. Each spec maps
    1:1 onto ``NewTopic(name, num_partitions=spec.partitions,
    replication_factor=-1, topic_configs=spec.configs)``. ``replication_factor=-1``
    lets the broker apply its default (required for MSK Serverless) and is supplied
    here because it is a uniform I/O-execution constant, not a per-topic decision.
    The existing topics are read once and only the missing ones are created, so a retry or
    a Start after a Stop sends no request per existing topic (those trip the throttle too).
    A topic that appears in between is left as-is (``TopicAlreadyExistsError`` swallowed).

    A topic Kafka refuses raises :class:`CdcSeedError` at once, naming it: the topics
    before it stay created and none after it is tried. kafka-python raises the error
    class of the first failing topic, ``InvalidTopicError`` (errno 17), both for a name
    Kafka does not allow and for one that differs from a topic already on the cluster
    only in a '.' against a '_'. No wait fixes either, and
    :func:`with_bootstrap_retry` would otherwise retry it for about two minutes and then
    blame the VPC, the security group and IAM.

    ``admin_factory`` is the injected test seam; it defaults to the real
    ``KafkaAdminClient`` (kwargs: ``bootstrap_servers`` + the IAM SASL args).
    """
    if not specs:
        return
    (
        KafkaAdminClient, _C, _P, _TP, NewTopic, TopicAlreadyExistsError, InvalidTopicError,
    ) = _import_kafka()
    from kafka.errors import NodeNotReadyError

    _sleep = sleep or time.sleep
    factory = admin_factory or KafkaAdminClient
    admin = factory(bootstrap_servers=bootstrap, **iam_sasl_args(region))
    try:
        existing = set(_throttle_tolerant(admin.list_topics, NodeNotReadyError, _sleep) or ())
        for spec in specs:
            if spec.name in existing:
                continue
            new_topic = NewTopic(
                name=spec.name,
                num_partitions=spec.partitions,
                replication_factor=-1,
                topic_configs=dict(spec.configs),
            )
            try:
                _throttle_tolerant(
                    lambda: admin.create_topics([new_topic]), NodeNotReadyError, _sleep
                )
            except TopicAlreadyExistsError:
                continue
            except InvalidTopicError as exc:
                # No "leave its table out": this runs in a submitted Start, which has
                # already fixed the table set (G16). The stack always creates its own MSK
                # cluster, so a redeploy gets one with no old topics and keeps the table.
                raise CdcSeedError(
                    f"Kafka refused to create the CDC topic {spec.name}: a topic already "
                    "on the cluster differs from it only in a '.' against a '_', or Kafka "
                    "does not allow the name. No connectors were created. Delete CDC "
                    "infrastructure and deploy it again (its new cluster has no old topics)."
                ) from exc
    finally:
        admin.close()


# --------------------------------------------------------------------------- #
# Offset read (no-clobber) + produce
# --------------------------------------------------------------------------- #
def read_existing_offset(
    bootstrap: str,
    region: str,
    topic: str,
    key_json: str,
    *,
    consumer_factory: Optional[Callable[..., Any]] = None,
) -> Optional[dict[str, Any]]:
    """Scan the compacted offsets topic for the latest value of ``key_json``.

    Returns the parsed offset dict, or ``None`` if the key has never been written
    (or the topic is empty / absent). Ported from ``seeder.py``: assigns all
    partitions, seeks to the beginning, and reads to the end, keeping the last
    value seen for the key. ``consumer_factory`` is the injected test seam.
    """
    import json

    (_A, KafkaConsumer, _P, TopicPartition, _NT, _E, _IT) = _import_kafka()
    factory = consumer_factory or KafkaConsumer
    consumer = factory(
        bootstrap_servers=bootstrap,
        enable_auto_commit=False,
        auto_offset_reset="earliest",
        consumer_timeout_ms=10000,
        **iam_sasl_args(region),
    )
    latest: Optional[dict[str, Any]] = None
    try:
        parts = consumer.partitions_for_topic(topic) or set()
        tps = [TopicPartition(topic, p) for p in parts]
        if not tps:
            return None
        consumer.assign(tps)
        consumer.seek_to_beginning(*tps)
        ends = consumer.end_offsets(tps)
        if not any(ends.values()):
            return None
        while True:
            recs = consumer.poll(timeout_ms=3000)
            if not recs:
                break
            for _tp, msgs in recs.items():
                for m in msgs:
                    k = m.key.decode() if m.key else None
                    if k == key_json and m.value:
                        try:
                            latest = json.loads(m.value.decode())
                        except Exception:  # noqa: BLE001
                            latest = None
            if all(consumer.position(tp) >= ends[tp] for tp in tps):
                break
    finally:
        consumer.close()
    return latest


def produce(
    bootstrap: str,
    region: str,
    topic: str,
    key_json: str,
    value_json: str,
    *,
    producer_factory: Optional[Callable[..., Any]] = None,
) -> None:
    """Produce ONE ``connect-offsets`` seed record and BLOCK on its result.

    Ported verbatim from ``seeder.py`` — the details are correctness, not
    optimization:

    * ``enable_idempotence=False`` is REQUIRED: with ``acks="all"`` kafka-python
      turns on the idempotent producer, which sends an ``InitProducerIdRequest``
      that MSK Serverless rejects (``ClusterAuthorizationFailedError``) unless the
      IAM role grants ``kafka-cluster:WriteDataIdempotently``. A single seed record
      needs no idempotence.
    * We BLOCK on the send Future's ``.get()`` so a broker-side failure (auth,
      RecordTooLarge, etc.) RAISES here instead of being swallowed. ``flush()``
      does not reliably raise, so a failed seed would otherwise return "success"
      and the source connector would start with NO seeded offset — silently losing
      every change between the Full Load watermark and CDC start.

    ``producer_factory`` is the injected test seam.
    """
    (_A, _C, KafkaProducer, _TP, _NT, _E, _IT) = _import_kafka()
    factory = producer_factory or KafkaProducer
    producer = factory(
        bootstrap_servers=bootstrap,
        key_serializer=lambda k: k.encode(),
        value_serializer=lambda v: v.encode(),
        acks="all",
        enable_idempotence=False,
        **iam_sasl_args(region),
    )
    try:
        future = producer.send(topic, key=key_json, value=value_json)
        future.get(timeout=30)  # raises KafkaError on failure
        producer.flush(timeout=30)
    finally:
        producer.close()


# --------------------------------------------------------------------------- #
# Orchestrator — mirrors seeder._seed, decisions delegated to cdc_kafka_prep
# --------------------------------------------------------------------------- #
# A freshly-created MSK Serverless cluster reports ACTIVE, and its bootstrap endpoint
# resolves, BEFORE the brokers will complete a SASL/IAM handshake. Measured on a real
# us-east-2 cluster: CREATE_COMPLETE at 06:50:01, the seed's single 30-second attempt failed
# at 06:51:03 with `KafkaTimeoutError: Unable to bootstrap from boot-...:9098`, and an
# otherwise IDENTICAL retry ~11 minutes later succeeded -- nothing was reconfigured in
# between. Every static precondition had been verified by hand in the meantime (app and MSK
# in the same subnets, 9098 inbound from the app's range, 9098 outbound, the cdc-external-seed
# IAM ARNs matching the live cluster, VPC DNS support and hostnames on), which is exactly the
# wasted hour this wait exists to prevent: the failure message named those three conditions,
# so it sent the operator auditing security groups for a broker warm-up.
#
# The budget must cover that ~11 minutes or it buys nothing. Each attempt carries
# kafka-python's own 30-second bootstrap timeout, so the wall clock is roughly
# attempts * (30s + delay).
BOOTSTRAP_WAIT_ATTEMPTS = 24
BOOTSTRAP_WAIT_DELAY_SECONDS = 5.0


def with_bootstrap_retry(
    what: str,
    fn: Callable[[], _T],
    *,
    bootstrap: str,
    attempts: int = BOOTSTRAP_WAIT_ATTEMPTS,
    delay_seconds: float = BOOTSTRAP_WAIT_DELAY_SECONDS,
    sleep: Optional[Callable[[float], None]] = None,
    log: Optional[Callable[[str], None]] = None,
) -> _T:
    """Run ``fn`` (one Kafka step), retrying while the brokers refuse a bootstrap.

    Wraps the REAL WORK, not a throwaway probe. It used to be
    ``await_kafka_bootstrap``: build an admin client, close it immediately, and hand the
    warm cluster to a caller that then bootstrapped again from scratch. Every kafka-python
    client shares one bootstrap path (``kafka/net/manager.py``), and each new client starts
    a fresh one -- so a partially-warm cluster could accept the probe and refuse the very
    next client, and ``ensure_topics`` had exactly one unprotected attempt. That is how a
    live PostgreSQL Start CDC failed with ``KafkaTimeoutError: Unable to bootstrap`` after
    the wait had already "succeeded": the retry protected the wrong call, so the error went
    to the generic handler and told the operator to audit a VPC, a security group and an IAM
    policy that were all correct (verified afterwards -- the same code bootstrapped in 0.17s
    once the brokers were warm).

    Retries any exception except :class:`CdcSeedError`, because a broker that is not ready
    yet surfaces differently depending on which client and which phase hit it. This module
    raises CdcSeedError only for failures no wait can fix (a missing extra or signer, or
    Kafka refusing a topic), so that one is re-raised at once, with its own message.
    Raises :class:`CdcSeedError` on exhaustion, with a message that does NOT send the
    operator back to the three static preconditions first: after this much waiting a
    warm-up is no longer the likely explanation, and saying so is the whole point of
    having waited.
    """
    _sleep = sleep or time.sleep
    last: Optional[BaseException] = None
    for attempt in range(1, max(1, attempts) + 1):
        try:
            result = fn()
        except CdcSeedError:
            raise
        except Exception as exc:  # noqa: BLE001 - any failure to reach MSK is retryable here
            last = exc
            if attempt == 1:
                _log(
                    log,
                    f"Waiting for the MSK brokers before {what} (a cluster reports ACTIVE "
                    "before it completes a SASL/IAM handshake; this can take several "
                    "minutes right after a create).",
                )
            elif attempt % 4 == 0:
                _log(
                    log,
                    f"Still waiting for the MSK brokers before {what} "
                    f"(attempt {attempt}/{attempts}): {type(exc).__name__}.",
                )
            if attempt < max(1, attempts):
                _sleep(delay_seconds)
            continue
        if attempt > 1:
            _log(log, f"MSK brokers accepted {what} on attempt {attempt}.")
        return result
    raise CdcSeedError(
        f"The MSK brokers at {bootstrap} did not accept {what} after {attempts} "
        f"attempts. A cluster created moments ago normally becomes reachable within a few "
        "minutes, so after this long the likely cause is the path rather than warm-up: "
        "check that this app runs inside the cdc-stack VPC, that its own security group lets "
        "it out on TCP 9098 to every MSK subnet (MskEgressCidr in the app's stack; the "
        "default does), that the cdc-stack's "
        "ConnectorSecurityGroup admits this app's range on TCP 9098, and that the task role "
        f"holds data-plane kafka-cluster permissions for the cluster. Last error: {last}"
    )


def seed_kafka_prep(
    *,
    bootstrap: str,
    region: str,
    offset_topic: str,
    offset_partitions: int | str = 1,
    sink_topics: Sequence[str],
    default_partitions: int | str,
    sink_topic_partitions_csv: Optional[str] = None,
    max_message_bytes: Optional[int | str] = None,
    dlq_topic: Optional[str] = None,
    connector_name: str,
    topic_prefix: str,
    watermark: Optional[Watermark] = None,
    admin_factory: Optional[Callable[..., Any]] = None,
    consumer_factory: Optional[Callable[..., Any]] = None,
    producer_factory: Optional[Callable[..., Any]] = None,
    sleep: Optional[Callable[[float], None]] = None,
    log: Optional[Callable[[str], None]] = None,
) -> str:
    """Do the full in-process CDC Kafka prep. Mirrors ``seeder._seed``.

    ALWAYS pre-creates the compacted offset topic + the per-table data topics + the
    DLQ topic (so the source and sink connectors can be created in parallel). Then,
    ONLY when ``watermark`` carries binlog coordinates, seeds the ``connect-offsets``
    record for a gapless Full Load -> CDC handoff, guarded by the read-modify-write
    no-clobber check so a legitimately-advanced connector is never rewound.

    Returns ``"true"`` when a seed record was produced, ``"skipped"`` when the seed
    was skipped (no watermark, or the live offset is already at/past it). Every
    decision (topic plan, offset record, no-clobber compare) is delegated to
    :mod:`cdc_kafka_prep`; this function only performs the Kafka I/O.

    Raises :class:`CdcSeedError` at once if the optional ``cdc-external`` extra is
    missing or Kafka refuses to create a topic, and after the broker wait if the brokers
    never accept a step.
    """
    # (1) ALWAYS: pre-create the topics. plan_topics is the canonical shaping.
    specs = plan_topics(
        offset_topic=offset_topic,
        offset_partitions=offset_partitions,
        sink_topics=list(sink_topics),
        default_partitions=default_partitions,
        partitions_map=parse_partitions_map(sink_topic_partitions_csv),
        max_message_bytes=max_message_bytes,
        dlq_topic=dlq_topic,
    )
    # FIRST Kafka contact. The retry wraps THIS call, not a probe before it: every
    # kafka-python client re-bootstraps from scratch, so a probe that closes its client
    # proves nothing about the next one (see :func:`with_bootstrap_retry`).
    _retry = functools.partial(
        with_bootstrap_retry, bootstrap=bootstrap, sleep=sleep, log=log
    )
    _retry(
        "creating the CDC topics",
        lambda: ensure_topics(
            bootstrap, region, specs, admin_factory=admin_factory, sleep=sleep
        ),
    )

    # (2) CONDITIONAL: seed the connect-offsets record only for a gapless handoff.
    if watermark is None or not watermark.binlog_file or watermark.binlog_position is None:
        return "skipped"

    key_json, _ = build_connect_offset_record(connector_name, topic_prefix, watermark)
    existing = _retry(
        "reading the committed offset",
        lambda: read_existing_offset(
            bootstrap, region, offset_topic, key_json, consumer_factory=consumer_factory
        ),
    )
    wm_compare: Mapping[str, Any] = {
        "file": watermark.binlog_file,
        "pos": watermark.binlog_position,
    }
    if offset_already_at_or_past(existing, wm_compare):
        return "skipped"

    key_json, value_json = build_connect_offset_record(
        connector_name, topic_prefix, watermark, base_offset=existing
    )
    _retry(
        "writing the offset seed",
        lambda: produce(
            bootstrap, region, offset_topic, key_json, value_json,
            producer_factory=producer_factory,
        ),
    )
    return "true"


__all__ = [
    "CdcSeedError",
    "with_bootstrap_retry",
    "ensure_topics",
    "iam_sasl_args",
    "produce",
    "read_existing_offset",
    "seed_kafka_prep",
]
