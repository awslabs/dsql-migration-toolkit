# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Aurora DSQL CDC-stack CloudFormation deployer (extracted from ``cdc_deployer.py``).

:class:`CdcStackDeployer` is the stateful boto3 wrapper over the cdc-stack's
CloudFormation / MSK / EC2 API surface -- discover / create / update / delete /
poll, ENI recovery, connector state + log tail -- plus its data types
(:class:`CdcStackDiscovery`, :class:`CdcDeployError`), the
:func:`build_cdc_stack_deployer` factory, and the ``_parse_unsupported_azs`` /
``_stack_absent_error`` helpers it uses. The ``run_cdc_*`` deploy ORCHESTRATION
stays in ``cdc_deployer.py`` and depends on this module one-directionally (this
module never imports the orchestration).
"""

from __future__ import annotations

import json
import logging
import re
from dataclasses import dataclass
from datetime import datetime
from typing import Iterable, Mapping, Optional, Sequence

from dsql_migrator.core.aws_session import (
    BotoSessionLike,
    app_stack_name,
    build_assumed_role_session,
    build_session,
)
from dsql_migrator.core.cdc import (
    CDC_PLACEHOLDER_PREFIX,
    CDC_STACK_NAME_LEGACY_PREFIX,
    CDC_STACK_NAME_PREFIX,
)
from dsql_migrator.core.cdc_coords import validate_binlog_file
from dsql_migrator.core.s3_ownership import (
    BucketOwnershipError,
    CallerAccount,
    OwnedBucket,
    is_missing,
    refusal_text,
)
from dsql_migrator.core.s3_provision import managed_bucket_remedy

_LOGGER = logging.getLogger(__name__)

# Stack statuses from which an UpdateStack can safely start. Anything in an
# *_IN_PROGRESS / ROLLBACK / FAILED state means a deploy is unsafe right now.
_STABLE_STACK_STATES = frozenset(
    {"CREATE_COMPLETE", "UPDATE_COMPLETE", "UPDATE_ROLLBACK_COMPLETE", "IMPORT_COMPLETE"}
)


def is_stable_stack_status(status: "Optional[str]") -> bool:
    """True when ``status`` is a settled CloudFormation state (an update may start).

    The public read of :data:`_STABLE_STACK_STATES`, so a UI that has only the raw
    status can ask the same question the deployer asks without reimplementing the set.
    A missing status is NOT stable -- "unknown" must never read as settled.
    """
    return bool(status) and str(status).strip().upper() in _STABLE_STACK_STATES


# A failed update that CloudFormation did not undo, and the command that undoes it. The stack is
# whole: deleting it instead loses the position the stream has reached.
_UNDO_COMMANDS = {
    "UPDATE_ROLLBACK_FAILED": "continue-update-rollback",
    "UPDATE_FAILED": "rollback-stack",
}


def stack_update_needs_undo(status: "Optional[str]") -> bool:
    """True for a stack a failed update left stuck, which one AWS command puts right. Pure."""
    return str(status or "").strip().upper() in _UNDO_COMMANDS


def undo_update_command(
    status: "Optional[str]", stack_name: str, region: "Optional[str]",
    stuck: "Sequence[str]" = (),
) -> str:
    """The command that undoes the failed update of a stack :func:`stack_update_needs_undo` is
    True for, after what the user must fill in; ``""`` for any other stack. ``stuck``: the
    resources a rollback could not restore, when known. Pure."""
    undo = _UNDO_COMMANDS.get(str(status or "").strip().upper())
    if undo is None:
        return ""
    skip = which = ""
    if undo == "continue-update-rollback":
        skip = f" --resources-to-skip {' '.join(stuck)}"
        if not stuck:
            skip = " --resources-to-skip <the resources that are UPDATE_FAILED>"
            which = (
                "The command needs the names of the resources that are UPDATE_FAILED: they are on "
                "the stack's Resources tab in the CloudFormation console. Leave out those whose "
                "reason is 'Resource update cancelled'. "
            )
    # The command comes last, so that it can be copied without a full stop.
    return (
        f"{which}Command: aws cloudformation {undo} --stack-name {stack_name}"
        f"{f' --region {region}' if region else ''}{skip}"
    )


def stuck_stack_remedy(
    status: str, stack_name: str, region: "Optional[str]", stuck: "Sequence[str]" = ()
) -> str:
    """What to do about a cdc-stack in a settled state that takes no update. ``stuck``: as
    :func:`undo_update_command`. Pure."""
    waiting = "Nothing is running, so waiting does not help."
    command = undo_update_command(status, stack_name, region, stuck)
    if not command:
        return f"{waiting} Use Delete CDC infrastructure, then deploy it again."
    return (
        f"{waiting} To keep the CDC infrastructure and the position the stream has reached, run "
        "the command below with AWS credentials that are allowed to update the stack. When the "
        "stack is UPDATE_ROLLBACK_COMPLETE, come back to the CDC step. Delete CDC infrastructure "
        f"also clears this, but loses that position. {command}"
    )


def _stack_parameters(stack: "Mapping[str, object]") -> "dict[str, str]":
    """The ``{ParameterKey: ParameterValue}`` map of one DescribeStacks stack. Pure.

    One reading of the CloudFormation shape for every describe the deployer does (the
    Start precondition, its re-read after a rollback recovery, and the status probe), so
    a stack with no ``Parameters`` key reads the same -- an empty map -- everywhere.
    """
    return {
        p.get("ParameterKey", ""): p.get("ParameterValue", "")
        for p in stack.get("Parameters", []) or []  # type: ignore[union-attr]
    }


def _stack_absent_error(exc: Exception) -> bool:
    """True when a ``describe_stacks`` failure means the stack does not EXIST (as
    opposed to a read/credential error).

    CloudFormation raises a ``ValidationError`` whose message is ``Stack with id
    <name> does not exist`` when the named stack is gone. The Delete path treats that
    as a successful vanish, so it must be told apart from a genuine read error
    (ExpiredToken / throttle / access lost), which has to surface rather than read as
    "the stack is gone" or "still in progress"."""
    response = getattr(exc, "response", None)
    code = ""
    if isinstance(response, dict):
        code = str(response.get("Error", {}).get("Code", ""))
    return "does not exist" in (code + " " + str(exc)).lower()


class CdcDeployError(RuntimeError):
    """A deploy precondition failed (bad stack state, unfilled placeholder, …)."""


@dataclass(frozen=True)
class CdcStackDiscovery:
    """Read-only facts about the target cdc-stack gathered before an update."""

    stack_status: str
    current_parameters: dict[str, str]
    is_stable: bool


# The resources whose event properties carry the start position a MySQL Start offered: the
# source connector's configuration, and on an older stack (core.cdc cdc_stack_is_older) the
# custom resource of its offset seeder.
MYSQL_SOURCE_RESOURCE_ID = "DebeziumSourceConnector"
SEEDER_RESOURCE_ID = "CdcStartPrepResource"
_STACK_RESOURCE_TYPE = "AWS::CloudFormation::Stack"
_CONNECTOR_RESOURCE_TYPE = "AWS::KafkaConnect::Connector"
#: :func:`rolled_back_start_offer_from_events` when no Start of the stack came as far as its
#: connectors: none of them offered a position, and nothing streamed. ``None`` is "unknown".
NOTHING_OFFERED: tuple = ()
# At most this many DescribeStackEvents pages (newest first) are read for a rolled-back
# Start's offer; that Start's update and its rollback normally fit in the first.
_OFFER_EVENT_PAGES = 5


def _offer_from_properties(logical_id: object, blob: object) -> Optional[tuple[str, int]]:
    """``(file, pos)`` from the ``ResourceProperties`` (a JSON object) of an event of the
    source connector or of an older stack's seeder. ``None`` for another resource, and when
    they are missing or malformed, or name no start position. Pure."""
    if not isinstance(blob, str):
        return None
    try:
        props = json.loads(blob)
    except ValueError:
        return None
    if not isinstance(props, dict):
        return None
    if logical_id == MYSQL_SOURCE_RESOURCE_ID:
        props = props.get("ConnectorConfiguration")
        file_key, pos_key = "start.position.file", "start.position.pos"
    elif logical_id == SEEDER_RESOURCE_ID:
        file_key, pos_key = "WatermarkBinlogFile", "WatermarkBinlogPos"
    else:
        return None
    if not isinstance(props, dict):
        return None
    file = str(props.get(file_key) or "").strip()
    pos = str(props.get(pos_key) or "").strip()
    if validate_binlog_file(file) is not None or not (pos.isascii() and pos.isdigit()):
        return None
    return file, int(pos)


def rolled_back_start_offer_from_events(
    events: "Iterable[Mapping]", stack_name: str
) -> "Optional[tuple[str, int] | tuple[()]]":
    """The binlog ``(file, pos)`` the stack's latest update -- a Start CloudFormation rolled
    back -- offered, from the stack's events NEWEST FIRST (as ``DescribeStackEvents``
    returns them); ``None`` when unknown. Pure (G26).

    The rollback restored the stack's parameters, but each event of the source connector (on
    an older stack: of its seeder) carries its ``ResourceProperties``. The newest one that
    names a start position in that update's FORWARD phase counts: after the stack-level
    ``UPDATE_IN_PROGRESS`` that began it, before its stack-level
    ``UPDATE_ROLLBACK_IN_PROGRESS``. The rollback phase carries the
    restored properties, and a continued rollback starts another rollback phase. The scan
    stops at that ``UPDATE_IN_PROGRESS``, so the caller's pagination stops there too.

    Only a stack-level event WITHOUT a ``DetailedStatus`` begins a phase. One that carries it
    reports a detail of a phase already begun (``CONFIGURATION_COMPLETE``: every resource
    reached that point, and one can still fail after it; ``VALIDATION_FAILED``: the template's
    properties failed validation), so it is skipped. An ``UPDATE_IN_PROGRESS`` with
    ``CONFIGURATION_COMPLETE`` before a connector's ``CREATE_FAILED`` therefore does not end
    the scan too early (G26 repair).

    An update that was rolled back before it came to a connector (its new plugins were
    refused, for example) offered nothing, so the update before it is judged, and so on back to
    the creation of the stack: :data:`NOTHING_OFFERED`. CloudFormation writes an event before it
    creates a resource, so a connector without one was never created.

    ``None`` (the caller fails closed) when the events end before that, the update did not roll
    back, or it came to a connector and no event of its forward phase names a start position
    (malformed properties, or a PostgreSQL source).
    """
    forward = rolled_back = connectors = False
    offer = None
    for event in events:
        logical = event.get("LogicalResourceId")
        if event.get("ResourceType") == _STACK_RESOURCE_TYPE and logical == stack_name:
            if event.get("DetailedStatus"):
                continue  # a point within a phase, not its start
            status = str(event.get("ResourceStatus") or "")
            if status == "UPDATE_ROLLBACK_IN_PROGRESS":
                forward = rolled_back = True
                offer = None
            elif status == "UPDATE_IN_PROGRESS":
                if connectors or not rolled_back:
                    return offer if forward else None
                forward = False
            elif status == "CREATE_IN_PROGRESS":
                return NOTHING_OFFERED if rolled_back and not connectors else None
            continue
        if event.get("ResourceType") == _CONNECTOR_RESOURCE_TYPE or logical in (
            MYSQL_SOURCE_RESOURCE_ID, SEEDER_RESOURCE_ID,
        ):
            connectors = True
        if forward and offer is None:
            offer = _offer_from_properties(logical, event.get("ResourceProperties"))
    return None


# MSK Serverless supports only a subset of a region's AZs and offers no API to
# list them; a subnet in an unsupported AZ makes MskCluster CREATE_FAILED with a
# reason like "unsupported availability zones: [ap-northeast-2d]" (one or more,
# comma-separated inside the brackets). This extracts those AZ names so the
# deploy can re-select subnets with them excluded.
_UNSUPPORTED_AZ_RE = re.compile(
    r"unsupported availability zones?:?\s*\[([^\]]*)\]", re.IGNORECASE
)


def _parse_unsupported_azs(reason: str) -> set[str]:
    """Extract the AZ names from an MSK "unsupported availability zones: [..]" reason.

    Returns an empty set when the reason is not that failure. Pure (no AWS)."""
    match = _UNSUPPORTED_AZ_RE.search(reason or "")
    if not match:
        return set()
    return {az.strip() for az in match.group(1).split(",") if az.strip()}


# How far before ``since`` a time-limited worker-log read starts: the app's clock and
# CloudWatch's event timestamps can differ by a little.
_LOG_SINCE_SKEW_SECONDS = 120


def read_connector_log_tail(
    logs,
    stack_name: str,
    connector_name: str,
    *,
    limit: int = 400,
    since: Optional[datetime] = None,
) -> str:
    """Recent worker-log lines of ``connector_name`` from a CloudWatch Logs client. Bounded.

    ``DescribeLogStreams`` on ``/msk-connect/<stack>-cdc`` (newest first, at most 10
    streams), then ``GetLogEvents`` on the first stream whose name contains
    ``connector_name`` (the newest ``limit`` events). Returns the messages joined with
    newlines, or ``""`` when no stream matches or on ANY error -- the log may not exist yet
    or permissions may be missing, so callers must treat it as advisory. Shared by the
    Start CDC failure path (:meth:`CdcStackDeployer.connector_log_tail`) and the
    Pipeline-health read of a stopped connector
    (``MskConnectController.connector_log_tail``).

    ``since`` (a Start's submit time) limits the read to events written from then on (less
    ``_LOG_SINCE_SKEW_SECONDS``): a connector name repeats across Starts and the log group
    keeps 30 days, so the newest stream can be an earlier Start's. ``GetLogEvents`` then
    filters by event time on the server, over every matching stream in turn (still at most
    10 described), and the first one with such events is returned. The stream ordering
    alone is not trusted for this: ``lastEventTimestamp`` is eventually consistent.
    Without ``since`` the read is unchanged.
    """
    log_group = f"/msk-connect/{stack_name}-cdc"
    try:
        streams = logs.describe_log_streams(
            logGroupName=log_group,
            orderBy="LastEventTime",
            descending=True,
            limit=10,
        ).get("logStreams", [])
        names = [
            s.get("logStreamName")
            for s in streams
            if connector_name in str(s.get("logStreamName", ""))
        ]
        if since is None:
            if not names:
                return ""
            events = logs.get_log_events(
                logGroupName=log_group,
                logStreamName=names[0],
                limit=limit,
                startFromHead=False,
            ).get("events", [])
            return "\n".join(str(e.get("message", "")) for e in events)
        start_ms = int(since.timestamp() * 1000) - _LOG_SINCE_SKEW_SECONDS * 1000
        for name in names:
            events = logs.get_log_events(
                logGroupName=log_group,
                logStreamName=name,
                limit=limit,
                startFromHead=False,
                startTime=start_ms,
            ).get("events", [])
            if events:
                return "\n".join(str(e.get("message", "")) for e in events)
        return ""
    except Exception:  # noqa: BLE001 - advisory only
        return ""


class CdcStackDeployer:
    """CloudFormation-driven cdc-stack updater (reuses existing MSK/VPC/plugins).

    Mirrors :class:`~dsql_migrator.core.msk_connect_controller.MskConnectController`:
    a region + optional profile, an injectable ``session`` for tests, and a tiny
    ``_client`` helper. All methods are read-only except :meth:`submit_update`.
    """

    def __init__(
        self,
        region: str,
        *,
        aws_profile: Optional[str] = None,
        session: Optional[BotoSessionLike] = None,
    ) -> None:
        self._region = region
        self._aws_profile = aws_profile
        self._session = session
        # When the cdc-stack template exceeds CloudFormation's 51,200-byte inline
        # TemplateBody limit, it must be uploaded to S3 and passed as TemplateURL.
        # The caller sets this to the managed bucket's NAME (s3_provision's
        # managed_bucket_name, checked and created when missing with the app's own identity)
        # so the deployer can stage the template there.
        self.template_s3_bucket: Optional[str] = None
        # This deployer's own account (sts:GetCallerIdentity), read once: the owner the
        # template upload asserts.
        self._caller_account = CallerAccount(lambda: self._client("sts"))
        # The bucket the template was last staged in, bound to that account: kept, so a
        # Start's preflight (preflight_template) and the update after it share what the
        # first owner-checked upload confirmed.
        self._template_bucket: Optional[OwnedBucket] = None

    def _client(self, service_name: str) -> object:
        session = self._session or build_session(self._aws_profile)
        return session.client(service_name, region_name=self._region)

    def caller_account_id(self) -> str:
        """This deployer's own AWS account ID (``sts:GetCallerIdentity``, read once).

        The expected owner of the managed bucket the template is staged in: the upload
        asserts it, so a bucket another account owns is refused. Raises
        :class:`~dsql_migrator.core.s3_ownership.BucketOwnershipError` when it cannot be read.
        """
        return self._caller_account.get()

    # CloudFormation's hard limit for an inline TemplateBody (bytes).
    _MAX_INLINE_TEMPLATE_BYTES = 51200

    def _template_kwargs(self, template_body: str) -> dict:
        """Return the CreateStack/UpdateStack template kwarg for ``template_body``.

        Small templates pass inline as ``TemplateBody``. A template over the
        51,200-byte inline limit is uploaded to the managed plugin bucket and passed
        as ``TemplateURL`` (CloudFormation allows up to ~460 KB via S3). Requires
        :attr:`template_s3_bucket` to be set for the oversize path; raises a clear
        :class:`CdcDeployError` otherwise.

        CloudFormation reads a TemplateURL by name and runs it with CAPABILITY_NAMED_IAM, and
        the URL cannot say who must own the bucket. So the upload asserts this deployer's own
        account as the bucket's owner (:meth:`caller_account_id`): in a bucket another account
        owns it fails, and :class:`CdcDeployError` stops the deploy before the stack is
        created or updated. A bucket cannot change owner without being deleted, so the object
        CloudFormation then reads is the one uploaded here.
        """
        if len(template_body.encode("utf-8")) <= self._MAX_INLINE_TEMPLATE_BYTES:
            return {"TemplateBody": template_body}
        if not self.template_s3_bucket:
            raise CdcDeployError(
                "cdc-stack template exceeds the 51,200-byte inline limit and no S3 "
                "bucket is set to stage it. This is a deploy-wiring bug: the plugin "
                "bucket name must be passed to the deployer for the TemplateURL path."
            )
        key = "cdc-plugins/cdc-stack.yaml"
        bucket_name = self.template_s3_bucket
        not_staged = "The cdc-stack template was not staged, so the stack was not changed"
        bucket = self._template_bucket
        if bucket is None or bucket.name != bucket_name:
            try:
                owner = self.caller_account_id()
                # The managed bucket's earlier name is refused with what to do about it there
                # (in most Regions, Start or Retry CDC again moves to the -an bucket).
                bucket = OwnedBucket(
                    self._client("s3"), bucket_name, owner,
                    remedy=managed_bucket_remedy(bucket_name, owner, self._region),
                )
            except BucketOwnershipError as exc:
                raise CdcDeployError(f"{not_staged}: {exc}") from exc
            except Exception as exc:  # noqa: BLE001 - e.g. no S3 client for this session
                raise CdcDeployError(
                    f"{not_staged}: {(str(exc).splitlines() or [type(exc).__name__])[0]}"
                ) from exc
            self._template_bucket = bucket
        try:
            bucket.put(key, template_body.encode("utf-8"))
        except Exception as exc:  # noqa: BLE001 - classified into an actionable refusal
            refusal = refusal_text(exc, bucket)
            if refusal is not None:
                raise CdcDeployError(f"{not_staged}: {refusal}") from exc
            if is_missing(exc):
                # Start CDC, Retry CDC and Deploy CDC infrastructure each check the tool's
                # bucket (and create it when missing) before staging, so this is a bucket
                # deleted since: running the action again creates it. Nothing here calls for
                # deleting the CDC infrastructure (that drops the stream position).
                raise CdcDeployError(
                    f"{not_staged}: S3 bucket '{bucket_name}' does not exist (it was deleted "
                    "after the tool checked it). Run the action again: Start CDC, Retry CDC "
                    "and Deploy CDC infrastructure check the bucket first and create it when "
                    "it is missing. Nothing was deleted."
                ) from exc
            raise CdcDeployError(
                f"{not_staged}: could not upload it to S3 bucket '{bucket_name}': "
                f"{(str(exc).splitlines() or [type(exc).__name__])[0]}"
            ) from exc
        # Use the REGION-SPECIFIC virtual-hosted S3 endpoint, not the global
        # ``s3.amazonaws.com`` (which targets us-east-1): a bucket outside us-east-1
        # (e.g. ap-northeast-2) accessed via the global endpoint returns S3
        # PermanentRedirect, and CloudFormation rejects/relocates the TemplateURL.
        # The managed plugin bucket is created in this deployer's region, so the
        # endpoint must match it.
        url = f"https://{bucket_name}.s3.{self._region}.amazonaws.com/{key}"
        return {"TemplateURL": url}

    def preflight_template(self, template_body: Optional[str]) -> None:
        """Stage ``template_body`` now, before the caller changes anything.

        Start CDC stages its template right before UpdateStack, after the column-exclusion
        overlay and the PostgreSQL publication repair have run. A
        template that cannot be staged there (its bucket owned by another account, missing,
        or this deployer's account unreadable) would stop the Start only once those changes
        were made. Staged first, it stops it while nothing has changed, with the same
        :class:`CdcDeployError`. Nothing to do for ``None`` (UsePreviousTemplate) or a
        template small enough to send inline, nor once this deployer has staged one in that
        bucket (the owner it asserted is confirmed); the CreateStack / UpdateStack after it
        stages the template again, owner-checked, right before its call.
        """
        if template_body is None:
            return
        staged = self._template_bucket
        if staged is not None and staged.confirmed and staged.name == self.template_s3_bucket:
            return
        self._template_kwargs(template_body)

    def discover_stack(self, stack_name: str) -> CdcStackDiscovery:
        """Read the stack's status + current parameters, validating preconditions.

        Raises :class:`CdcDeployError` when the stack is missing, in an unstable
        (in-progress / rollback) state, or still carries an unfilled
        ``<FILL_ME:`` placeholder in its current parameters -- so an update is
        never submitted against a stack that cannot accept one.
        """
        try:
            client = self._client("cloudformation")
            response = client.describe_stacks(StackName=stack_name)
        except Exception as exc:  # noqa: BLE001 - surface as a typed precondition error
            raise CdcDeployError(
                f"Could not find or read the cdc-stack '{stack_name}'. Deploy the "
                f"cdc-stack once first (it creates MSK, the VPC, and the plugins)."
            ) from exc
        stacks = response.get("Stacks", []) or []
        if not stacks:
            raise CdcDeployError(f"cdc-stack '{stack_name}' not found.")
        stack = stacks[0]
        status = str(stack.get("StackStatus", ""))
        params = _stack_parameters(stack)
        unfilled = [k for k, v in params.items() if str(v).startswith(CDC_PLACEHOLDER_PREFIX)]
        if unfilled:
            raise CdcDeployError(
                "The cdc-stack still has unfilled placeholder parameters "
                f"({', '.join(sorted(unfilled))}). Fill them and redeploy the "
                "cdc-stack before starting CDC from here."
            )
        # Auto-recover a wedged rollback. A connector UpdateConnector that fails
        # leaves the connector not-RUNNING, and CloudFormation's automatic rollback
        # then also fails on that same resource ("only valid for RUNNING"), parking
        # the stack in UPDATE_ROLLBACK_FAILED -- from which NO further update can be
        # submitted. Recover by continuing the rollback while skipping the stuck
        # resource(s): the connector itself is left as-is (typically still RUNNING
        # from before the failed update), and the stack returns to
        # UPDATE_ROLLBACK_COMPLETE so the next Start/Retry can proceed. This turns a
        # dead-end that previously required manual CLI intervention into a
        # self-healing precondition.
        not_recovered = ""
        if status == "UPDATE_ROLLBACK_FAILED":
            status, not_recovered = self._recover_rollback_failed(stack_name)
            params = _stack_parameters(
                client.describe_stacks(StackName=stack_name).get("Stacks", [{}])[0]
            )
        is_stable = status in _STABLE_STACK_STATES
        if not is_stable:
            if status.endswith("_IN_PROGRESS"):
                raise CdcDeployError(
                    f"cdc-stack '{stack_name}' is '{status}', not a stable state. "
                    "Wait for the current operation to finish, then try again."
                )
            stuck = (
                self._rollback_stuck_resources(stack_name)
                if status == "UPDATE_ROLLBACK_FAILED" else ()
            )
            raise CdcDeployError(
                f"cdc-stack '{stack_name}' is stuck in '{status}'. "
                + ("Its last update failed and was not undone. "
                   if stack_update_needs_undo(status) else "")
                + not_recovered
                + stuck_stack_remedy(status, stack_name, self._region, stuck)
            )
        return CdcStackDiscovery(
            stack_status=status, current_parameters=params, is_stable=is_stable
        )

    def _rollback_stuck_resources(self, stack_name: str) -> list[str]:
        """The resources a failed rollback could not restore; ``[]`` when unreadable.

        Only the ones ``ResourcesToSkip`` takes: ``UPDATE_FAILED``, and not because another
        resource's failure cancelled their own update.
        """
        try:
            resources = self._client("cloudformation").describe_stack_resources(
                StackName=stack_name
            ).get("StackResources", []) or []
        except Exception as exc:  # noqa: BLE001 - best-effort
            _LOGGER.warning("Could not read the resources of cdc-stack %s: %s", stack_name, exc)
            return []
        return sorted(
            {
                r["LogicalResourceId"]
                for r in resources
                if r.get("LogicalResourceId")
                and r.get("ResourceStatus") == "UPDATE_FAILED"
                and "cancelled" not in str(r.get("ResourceStatusReason", "")).lower()
            }
        )

    def _recover_rollback_failed(self, stack_name: str) -> tuple[str, str]:
        """Continue a failed rollback, skipping the resource(s) that are stuck.

        Calls ``continue_update_rollback`` with :meth:`_rollback_stuck_resources` in
        ``ResourcesToSkip`` (CloudFormation leaves those resources untouched and completes
        the rollback), waits for the stack to settle and returns the resulting status, and
        ``""`` or a sentence on why the call was refused (an app stack created from an
        earlier template does not grant it) for the caller's message.
        """
        client = self._client("cloudformation")
        stuck = self._rollback_stuck_resources(stack_name)
        kwargs = {"StackName": stack_name}
        if stuck:
            kwargs["ResourcesToSkip"] = stuck  # type: ignore[assignment]
        try:
            client.continue_update_rollback(**kwargs)  # type: ignore[attr-defined]
        except Exception as exc:  # noqa: BLE001 - reported with what to do instead
            _LOGGER.warning("continue-update-rollback of cdc-stack %s failed: %s", stack_name, exc)
            return "UPDATE_ROLLBACK_FAILED", (
                "The tool tried to finish the rollback and could not: "
                f"{(str(exc).splitlines() or [type(exc).__name__])[0]}. "
            )
        # Poll briefly for the cleanup to settle (it is fast -- it only skips). The first
        # read waits too: right after the call the stack can still show its old status.
        import time as _time

        for _ in range(60):
            _time.sleep(5)
            current = self.stack_status(stack_name)
            if current and not current.endswith("IN_PROGRESS"):
                return current, ""
        return "UPDATE_ROLLBACK_IN_PROGRESS", ""

    def failed_resources(self, stack_name: str) -> "list[dict[str, str]]":
        """The stack's resources whose last operation FAILED, as
        ``{"logical", "physical", "type"}``.

        Raises when they cannot be read: that is not "none failed"."""
        response = self._client("cloudformation").describe_stack_resources(
            StackName=stack_name
        )
        return [
            {
                "logical": str(r.get("LogicalResourceId") or ""),
                "physical": str(r.get("PhysicalResourceId") or ""),
                "type": str(r.get("ResourceType") or ""),
            }
            for r in response.get("StackResources", []) or []
            if str(r.get("ResourceStatus", "")).endswith("FAILED")
        ]

    def delete_detached_enis(self, resources: "Sequence[dict[str, str]]") -> None:
        """Delete the detached ENIs that pin the given subnets / security groups.

        The in-VPC Lambda of an older stack leaves AWS-managed (hyperplane) ENIs behind
        when it is deleted, and AWS reclaims them asynchronously (minutes to tens of
        minutes). While they linger, deleting the connector subnets / security group
        fails, so the whole stack lands in DELETE_FAILED. Those ENIs are
        ``status=available`` (detached) and safe to delete directly. Best effort."""
        subnet_ids = [
            r["physical"]
            for r in resources
            if r.get("type") == "AWS::EC2::Subnet" and r.get("physical")
        ]
        sg_ids = [
            r["physical"]
            for r in resources
            if r.get("type") == "AWS::EC2::SecurityGroup" and r.get("physical")
        ]
        try:
            ec2 = self._client("ec2")
            enis: list[dict] = []
            for name, values in (("subnet-id", subnet_ids), ("group-id", sg_ids)):
                if values:
                    enis += (
                        ec2.describe_network_interfaces(
                            Filters=[{"Name": name, "Values": values}]
                        ).get("NetworkInterfaces", [])
                        or []
                    )
            # Only detached ENIs can be deleted; an in-use one is still being
            # reclaimed by AWS and will free up shortly (a later retry catches it).
            for eni_id in dict.fromkeys(
                eni.get("NetworkInterfaceId")
                for eni in enis
                if eni.get("NetworkInterfaceId") and eni.get("Status") == "available"
            ):
                try:
                    ec2.delete_network_interface(NetworkInterfaceId=eni_id)
                except Exception:  # noqa: BLE001 - best effort per ENI
                    pass
        except Exception:  # noqa: BLE001 - ENI cleanup is best effort
            pass

    def submit_update(
        self,
        stack_name: str,
        overrides: Sequence[tuple[str, str]],
        *,
        template_body: Optional[str] = None,
    ) -> bool:
        """UpdateStack with tool-known overrides; all other params unchanged.

        ``overrides`` are the ``(ParameterKey, ParameterValue)`` pairs the tool
        sets (table list, topics, DLQ, DSQL endpoint, DeploySink, …). Every other
        parameter is passed as ``UsePreviousValue=True`` so infra (VPC, MSK,
        plugins, secrets, role) is untouched. Returns ``True`` when an update was
        submitted, ``False`` when CloudFormation reports no changes (idempotent
        re-click: the connectors already match the requested config).

        When ``template_body`` is supplied, the update uses the new template
        instead of ``UsePreviousTemplate``. This is required when the template
        has new parameters that the deployed stack doesn't know about yet.
        """
        client = self._client("cloudformation")
        override_keys = {k for k, _ in overrides}
        # Read current params to know which keys to carry forward unchanged.
        described = client.describe_stacks(StackName=stack_name)  # type: ignore[attr-defined]
        current = described.get("Stacks", [{}])[0].get("Parameters", []) or []
        param_list = [
            {"ParameterKey": key, "ParameterValue": value} for key, value in overrides
        ]
        for p in current:
            key = p.get("ParameterKey")
            if key and key not in override_keys:
                param_list.append({"ParameterKey": key, "UsePreviousValue": True})
        # Staged BEFORE the update call, outside its error wrapping: a template that could
        # not be staged (the bucket refused, say) is reported as itself -- UpdateStack was
        # never sent -- with _template_kwargs' own CdcDeployError.
        if template_body is not None:
            template_kwargs = self._template_kwargs(template_body)
        else:
            template_kwargs = {"UsePreviousTemplate": True}
        try:
            client.update_stack(  # type: ignore[attr-defined]
                StackName=stack_name,
                **template_kwargs,
                Parameters=param_list,
                Capabilities=["CAPABILITY_NAMED_IAM"],
            )
            return True
        except Exception as exc:  # noqa: BLE001
            # "No updates are to be performed" is success: connectors already match.
            if "No updates are to be performed" in str(exc):
                return False
            raise CdcDeployError(f"UpdateStack failed: {str(exc).splitlines()[0]}") from exc

    def poll_events(self, stack_name: str, since: datetime) -> list[tuple[datetime, str]]:
        """Return stack events newer than ``since``, oldest-first, as log lines.

        ``describe_stack_events`` returns newest-first; this reverses to
        chronological order and formats each as
        ``"<LogicalResourceId> <ResourceStatus> <reason>"`` for the progress log.
        Best-effort: any error yields an empty list (the poll loop keeps going).
        """
        try:
            client = self._client("cloudformation")
            response = client.describe_stack_events(StackName=stack_name)
        except Exception:  # noqa: BLE001 - transient read; skip this poll
            return []
        events = response.get("StackEvents", []) or []
        out: list[tuple[datetime, str]] = []
        for ev in events:
            ts = ev.get("Timestamp")
            if not isinstance(ts, datetime):
                continue
            if ts <= since:
                continue
            res = ev.get("LogicalResourceId", "")
            state = ev.get("ResourceStatus", "")
            reason = ev.get("ResourceStatusReason", "")
            msg = f"{res} {state}" + (f" — {reason}" if reason else "")
            out.append((ts, msg))
        out.sort(key=lambda x: x[0])
        return out

    def rolled_back_start_offer(
        self, stack_name: str
    ) -> "Optional[tuple[str, int] | tuple[()]]":
        """The binlog ``(file, pos)`` the stack's latest update -- a Start CloudFormation
        rolled back -- offered, :data:`NOTHING_OFFERED`, or ``None``
        (:func:`rolled_back_start_offer_from_events`). Read-only ``DescribeStackEvents``: at
        most :data:`_OFFER_EVENT_PAGES` pages, and none after the one holding the stack-level
        ``UPDATE_IN_PROGRESS`` (with no ``DetailedStatus``) that began the update that says it.
        ``None`` on ANY read error: unknown, which
        the caller fails closed on (G26). The stack-phase probe reads it, and so does the
        Start CDC worker for its own describe (G26 repair)."""
        try:
            client = self._client("cloudformation")

            def _events():
                token = None
                for _ in range(_OFFER_EVENT_PAGES):
                    page = (
                        client.describe_stack_events(StackName=stack_name, NextToken=token)
                        if token
                        else client.describe_stack_events(StackName=stack_name)
                    )
                    yield from page.get("StackEvents", []) or []
                    token = page.get("NextToken")
                    if not token:
                        return

            return rolled_back_start_offer_from_events(_events(), stack_name)
        except Exception:  # noqa: BLE001 - unreadable: the offer is unknown
            return None

    def seeder_eni_count(self, stack_name: str) -> Optional[int]:
        """Count the still-present ENIs of an older stack's in-VPC seeder Lambda, or ``None``
        if unknown.

        During the DELETE of such a stack, ``MskCluster`` cannot go until AWS reclaims the
        Lambda's ENIs on the connector security group, which takes
        ~15-20 min and produces NO CloudFormation events -- so the deploy log looks
        frozen through the longest part of the teardown. Counting these ENIs each poll
        lets the progress loop report what it is actually waiting on ("still reclaiming
        N seeder network interface(s)") and detect when they clear.

        Resolves the connector security group from the stack's own resources (the
        stack still exists while the delete runs), then counts interface-type
        ``lambda`` ENIs on it. Read-only and best-effort: ``None`` on any error (the
        caller simply skips the line that poll), ``0`` when the SG is resolvable but
        holds no such ENI (reclaimed / never created).
        """
        try:
            cfn = self._client("cloudformation")
            resources = cfn.describe_stack_resources(StackName=stack_name).get(
                "StackResources", []
            ) or []
        except Exception:  # noqa: BLE001 - stack may be gone / transient read
            return None
        sg_id = next(
            (
                r.get("PhysicalResourceId")
                for r in resources
                if r.get("LogicalResourceId") == "ConnectorSecurityGroup"
                and r.get("PhysicalResourceId")
            ),
            None,
        )
        if not sg_id:
            return None
        try:
            ec2 = self._client("ec2")
            enis = ec2.describe_network_interfaces(
                Filters=[
                    {"Name": "group-id", "Values": [sg_id]},
                    {"Name": "interface-type", "Values": ["lambda"]},
                ]
            ).get("NetworkInterfaces", []) or []
        except Exception:  # noqa: BLE001 - ENI read is advisory
            return None
        return len(enis)

    def find_unsupported_azs(self, stack_name: str) -> set[str]:
        """Scan stack events for an MSK "unsupported availability zones" failure.

        Returns the AZ names MSK Serverless rejected (e.g. ``{"ap-northeast-2d"}``)
        across all failure events, or an empty set when no such reason is present.
        Best-effort: any read error yields an empty set. Used by the deploy retry
        to re-select connector subnets with the unsupported AZ(s) excluded.
        """
        try:
            client = self._client("cloudformation")
            response = client.describe_stack_events(StackName=stack_name)
        except Exception:  # noqa: BLE001
            return set()
        azs: set[str] = set()
        for ev in response.get("StackEvents", []) or []:
            azs |= _parse_unsupported_azs(ev.get("ResourceStatusReason", ""))
        return azs

    def stack_status_checked(self, stack_name: str) -> Optional[str]:
        """Return the stack's current StackStatus, RAISING on a read error.

        Returns ``None`` ONLY when the stack genuinely does not exist (a
        CloudFormation ``ValidationError`` "… does not exist"). Any OTHER failure --
        an expired/now-unauthorized credential, throttling, a transient network error
        -- is RAISED so a wait loop can classify it (fail fast on a terminal auth
        error, tolerate a few transient ones) instead of collapsing it to ``None``
        and mistaking it for "still in progress". Mirrors :meth:`connector_state`,
        which raises for the same reason; :meth:`stack_status` wraps this and swallows
        for best-effort callers."""
        client = self._client("cloudformation")
        try:
            stacks = client.describe_stacks(StackName=stack_name).get("Stacks", [])
        except Exception as exc:  # noqa: BLE001 - distinguish "gone" from "read error"
            if _stack_absent_error(exc):
                return None  # genuinely gone (a Delete-path vanish is a success)
            raise
        return str(stacks[0].get("StackStatus")) if stacks else None

    def stack_status(self, stack_name: str) -> Optional[str]:
        """Return the stack's current StackStatus, or ``None`` on ANY error.

        Best-effort snapshot for callers that only want the status if it is cheaply
        readable (fast-path skips). A wait loop that must tell a terminal credential
        error apart from "still in progress" uses :meth:`stack_status_checked`."""
        try:
            return self.stack_status_checked(stack_name)
        except Exception:  # noqa: BLE001 - best-effort snapshot
            return None

    def connector_state(self, connector_name: str) -> Optional[str]:
        """Return the named connector's ``connectorState``, or ``None`` if it is not
        present in the (successfully read) connector list.

        Raises on an API/read error (credential expiry, throttle, permission) rather
        than swallowing it to ``None``. A swallowed read error is indistinguishable
        from "connector absent"/"still creating", so it made a RUNNING-wait poll
        (:func:`_wait_connector_running`) loop on "creating…" forever with no surfaced
        cause -- the observed failure where a RUNNING source never advanced to the
        sink pass. Callers that only want a best-effort snapshot (fast-path skips)
        wrap this and treat any error as ``None``; the RUNNING-wait treats a raised
        error as a bounded-retry / fail-with-cause signal."""
        client = self._client("kafkaconnect")
        for c in client.list_connectors().get("connectors", []) or []:
            if c.get("connectorName") == connector_name:
                return str(c.get("connectorState"))
        return None

    def connector_log_tail(
        self,
        stack_name: str,
        connector_name: str,
        *,
        limit: int = 400,
        since: Optional[datetime] = None,
    ) -> str:
        """Return recent worker-log lines for ``connector_name`` (best-effort).

        MSK Connect writes the *real* failure cause (e.g. a partition-quota
        rejection, a DB connection timeout, a missing class) to the connector's
        CloudWatch worker log -- the CloudFormation stack event for a CREATE_FAILED
        connector is only a generic ``GeneralServiceException``. This reads the
        newest stream of the cdc-stack log group (/msk-connect/<stack>-cdc) for
        that connector and returns its joined messages, so failure handlers can
        classify the cause. Returns ``""`` on any error (the log may not exist yet,
        or permissions may be missing) -- callers must treat it as advisory. The
        read itself is :func:`read_connector_log_tail`, shared with the poll-time
        controller (``since``: only events written from then on).
        """
        try:
            logs = self._client("logs")
        except Exception:  # noqa: BLE001 - advisory only
            return ""
        return read_connector_log_tail(
            logs, stack_name, connector_name, limit=limit, since=since
        )

    # -- First-deploy / teardown (create_stack / delete_stack) ---------------

    def describe_stack_or_none(self, stack_name: str) -> Optional[CdcStackDiscovery]:
        """Return discovery facts for the stack, or ``None`` if it does not exist.

        Unlike :meth:`discover_stack`, this never raises on an absent / unstable
        / placeholder-bearing stack -- it is the "does this stack already exist,
        and in what state?" probe the Deploy-infra and Delete-infra flows use to
        pick the right branch. Returns ``None`` only when the stack truly does
        not exist; re-raises (as :class:`CdcDeployError`) on unexpected API
        errors so real failures are not silently treated as "absent".
        """
        try:
            client = self._client("cloudformation")
            response = client.describe_stacks(StackName=stack_name)
        except Exception as exc:  # noqa: BLE001
            msg = str(exc)
            if "does not exist" in msg or "Stack with id" in msg:
                return None
            raise CdcDeployError(
                f"Could not check cdc-stack '{stack_name}': {msg.splitlines()[0]}"
            ) from exc
        stacks = response.get("Stacks", []) or []
        if not stacks:
            return None
        stack = stacks[0]
        status = str(stack.get("StackStatus", ""))
        params = _stack_parameters(stack)
        return CdcStackDiscovery(
            stack_status=status,
            current_parameters=params,
            is_stable=status in _STABLE_STACK_STATES,
        )

    def list_cdc_stacks(self) -> list[tuple[str, str]]:
        """List every CloudFormation stack in this region in the cdc-stack family
        (canonical ``dsql-cdc-*`` OR legacy ``mysql-dsql-cdc-*``, excluding
        ``DELETE_COMPLETE``), as ``(stack_name, stack_status)`` pairs.

        Account-scoped discovery so the CDC screen can find infrastructure a prior
        or other session already deployed under a name the current session no
        longer remembers -- without it, a reset session (the app is single-task and
        loses in-memory state on an ECS task replacement) shows a fresh "deploy"
        flow and can silently create a SECOND, costly MSK stack. ``ListStacks`` has
        no server-side name filter, so names are filtered client-side by
        :data:`~dsql_migrator.core.cdc.CDC_STACK_NAME_PREFIX` and
        :data:`~dsql_migrator.core.cdc.CDC_STACK_NAME_LEGACY_PREFIX`. Matching BOTH
        prefixes is what keeps a pre-existing ``mysql-dsql-cdc-*`` deployment
        discoverable (and therefore adoptable) after the canonical prefix changed to
        ``dsql-cdc-``, so a legacy stack is never orphaned in favor of a new one.

        Best-effort: returns ``[]`` on any read error (e.g. the deploy role lacks
        ``cloudformation:ListStacks``), so this discovery is purely additive and
        never blocks the screen. A caller that decides something from "none" uses
        :meth:`list_cdc_stacks_checked`. Paginates via ``NextToken``.
        """
        _ok, stacks = self.list_cdc_stacks_checked()
        return stacks

    def list_cdc_stacks_checked(self) -> "tuple[bool, list[tuple[str, str]]]":
        """``(read_succeeded, stacks)``: :meth:`list_cdc_stacks`, with a failed read told
        apart from an account that has no cdc-stack."""
        try:
            client = self._client("cloudformation")
            found: list[tuple[str, str]] = []
            token: Optional[str] = None
            while True:
                resp = (
                    client.list_stacks(NextToken=token)  # type: ignore[attr-defined]
                    if token
                    else client.list_stacks()  # type: ignore[attr-defined]
                )
                for summary in resp.get("StackSummaries", []) or []:
                    name = str(summary.get("StackName", ""))
                    status = str(summary.get("StackStatus", ""))
                    in_family = name.startswith(
                        (CDC_STACK_NAME_PREFIX, CDC_STACK_NAME_LEGACY_PREFIX)
                    )
                    if in_family and status != "DELETE_COMPLETE":
                        found.append((name, status))
                token = resp.get("NextToken")
                if not token:
                    break
            return True, found
        except Exception:  # noqa: BLE001 - best-effort; discovery must never block
            return False, []

    @staticmethod
    def _app_stack_tags(client: object) -> list[dict]:
        """The tags of the stack this app runs in, without the ones AWS gave it, which a request
        cannot name; none on a local machine. A failed read is logged: where tags are required,
        CloudFormation then says what is missing."""
        name = app_stack_name()
        if not name:
            return []
        try:
            found = client.describe_stacks(StackName=name)["Stacks"]  # type: ignore[attr-defined]
            return [
                {"Key": tag["Key"], "Value": tag["Value"]}
                for tag in found[0].get("Tags") or ()
                if not tag["Key"].lower().startswith("aws:")
            ]
        except Exception:  # noqa: BLE001 - tags must not stop a deploy
            _LOGGER.warning(
                "The tags of the app's stack %s could not be read, so the CDC stack gets none.",
                name, exc_info=True,
            )
            return []

    def create_stack(
        self, stack_name: str, template_body: str, parameters: Sequence[tuple[str, str]]
    ) -> None:
        """``create_stack`` the cdc-stack with the full parameter set.

        ``parameters`` are every ``(ParameterKey, ParameterValue)`` pair -- on a
        create there is no previous state, so each is passed explicitly (no
        ``UsePreviousValue``). ``CAPABILITY_NAMED_IAM`` is required (the template
        creates a named execution role). Raises :class:`CdcDeployError` if the
        stack already exists (the caller should use the Start flow instead) or on
        any other API error. Does not wait; the caller polls ``stack_status``.

        The stack gets the tags of the app's own stack, and its resources get them from it:
        the CDC infrastructure is most of what a migration costs, and a company that requires
        tags refuses a resource without them. An update that gives no tags keeps them.
        """
        client = self._client("cloudformation")
        param_list = [
            {"ParameterKey": key, "ParameterValue": value} for key, value in parameters
        ]
        # Staged before the create call, outside its error handling (as in submit_update): a
        # template that could not be staged is reported as itself, never as "already exists".
        template_kwargs = self._template_kwargs(template_body)
        tags = self._app_stack_tags(client)
        if tags:
            template_kwargs = {**template_kwargs, "Tags": tags}
        try:
            client.create_stack(  # type: ignore[attr-defined]
                StackName=stack_name,
                Parameters=param_list,
                Capabilities=["CAPABILITY_NAMED_IAM"],
                **template_kwargs,
            )
        except Exception as exc:  # noqa: BLE001
            if "AlreadyExistsException" in str(exc) or "already exists" in str(exc):
                raise CdcDeployError(
                    f"cdc-stack '{stack_name}' already exists. Use Start CDC to "
                    "begin replication, or Delete CDC infrastructure first."
                ) from exc
            raise CdcDeployError(
                f"CreateStack failed: {str(exc).splitlines()[0]}"
            ) from exc

    def delete_stack(self, stack_name: str, *, retain: Sequence[str] = ()) -> None:
        """``delete_stack`` the whole cdc-stack. Does not wait; caller polls.

        ``retain`` names the logical resources to leave behind, which CloudFormation
        accepts only for a DELETE_FAILED stack."""
        kwargs: dict = {"StackName": stack_name}
        if retain:
            kwargs["RetainResources"] = list(retain)
        try:
            client = self._client("cloudformation")
            client.delete_stack(**kwargs)  # type: ignore[attr-defined]
        except Exception as exc:  # noqa: BLE001
            raise CdcDeployError(
                f"DeleteStack failed: {str(exc).splitlines()[0]}"
            ) from exc

    def get_stack_output(self, stack_name: str, output_key: str) -> Optional[str]:
        """Return a named stack Output value (e.g. ``MskClusterArn``), or ``None``."""
        try:
            client = self._client("cloudformation")
            stacks = client.describe_stacks(StackName=stack_name).get("Stacks", []) or []
            if not stacks:
                return None
            for out in stacks[0].get("Outputs", []) or []:
                if out.get("OutputKey") == output_key:
                    return str(out.get("OutputValue"))
        except Exception:  # noqa: BLE001
            return None
        return None

    def get_bootstrap_brokers(self, cluster_arn: str) -> str:
        """Return the MSK Serverless IAM bootstrap broker string for the cluster.

        The bootstrap string is NOT available via CloudFormation Ref/GetAtt for a
        serverless cluster, so it must be read from the MSK management API after
        the cluster is ACTIVE. It is stable for the cluster's lifetime, so the
        Start flow re-fetches it each time. Raises :class:`CdcDeployError` if the
        call fails or no SASL/IAM endpoint is returned.
        """
        try:
            client = self._client("kafka")
            response = client.get_bootstrap_brokers(ClusterArn=cluster_arn)  # type: ignore[attr-defined]
        except Exception as exc:  # noqa: BLE001
            raise CdcDeployError(
                f"Could not read MSK bootstrap brokers: {str(exc).splitlines()[0]}"
            ) from exc
        brokers = response.get("BootstrapBrokerStringSaslIam") or ""
        if not brokers:
            raise CdcDeployError(
                "MSK cluster returned no SASL/IAM bootstrap endpoint "
                "(is the cluster ACTIVE yet?)."
            )
        return str(brokers)


def build_cdc_stack_deployer(
    region: str,
    *,
    aws_profile: Optional[str] = None,
    assume_role_arn: Optional[str] = None,
    sts_client: Optional[object] = None,
    session_factory: Optional[object] = None,
) -> CdcStackDeployer:
    """Build a deployer for the given region, optionally via an assumed role.

    When ``assume_role_arn`` is set, the deployer's clients act AS that role
    (an ``sts:AssumeRole`` is performed up front) -- this is how the privileged
    cdc-stack CloudFormation/MSK/IAM operations run under a dedicated least-
    privilege deploy role instead of the long-running app's own identity. When it
    is ``None`` (local dev / admin creds), behavior is unchanged: the deployer
    builds clients from the profile-aware shared session on demand.

    ``sts_client`` / ``session_factory`` are test seams forwarded to
    :func:`~dsql_migrator.core.aws_session.build_assumed_role_session`.
    """
    if assume_role_arn:
        from dsql_migrator.core.aws_session import build_assumed_role_session

        session = build_assumed_role_session(
            assume_role_arn,
            sts_client=sts_client,
            aws_profile=aws_profile,
            region=region,
            session_factory=session_factory,  # type: ignore[arg-type]
        )
        return CdcStackDeployer(region, session=session)
    return CdcStackDeployer(region, aws_profile=aws_profile)
