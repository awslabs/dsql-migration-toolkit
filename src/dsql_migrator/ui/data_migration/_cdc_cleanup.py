# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""What a CDC teardown still has to clean up that the cdc-stack does not own.

A record (one per stack name, ``DataMigrationState.cdc_cleanup_records``; a slot on another
source than the one the name is used for now has its own, :func:`set_aside_slot`, and so have
the resources of a stack whose name is used again, :func:`set_aside_retained`) holds the
replication slot and publication on a PostgreSQL source, the source-credentials secret and
the resources CloudFormation left behind, with what a later run needs to finish: the region,
role and profile, the non-secret source identity, when the delete was submitted and the
stack parameters it read (``core.cdc_deployer.run_cdc_delete``'s ``on_step``). Never a
credential. Everything here is pure: no AWS or database call.
"""

from __future__ import annotations

from datetime import datetime, timezone
from typing import Optional

from dsql_migrator.core import cdc_pg_slot
from dsql_migrator.core.cdc_deployer import (
    BILLED_RESOURCE_TYPES,
    describe_retained_resources,
)
from dsql_migrator.core.secrets import app_owns_source_secret, cdc_source_secret_name
from dsql_migrator.ui.data_migration._cdc_source_check import CdcSource, cdc_stack_source


def new_cleanup_record(
    stack: str,
    *,
    region: str,
    role_arn: Optional[str],
    profile: Optional[str],
    source: Optional[tuple],
    require_tls: Optional[bool],
    secret: bool,
    captured: Optional[dict] = None,
    submitted_at: Optional[str] = None,
    slot_reused: bool = False,
    submitted: Optional[bool] = None,
    cluster: Optional[str] = None,
) -> dict:
    """The record of a delete that is about to be submitted. JSON-safe.

    ``slot_reused``: a Full Load has created the slot again since the delete was first
    submitted (``DataMigrationState.reuse_cdc_slot``), so it is no leftover.
    ``submitted``: ``True`` when CloudFormation accepted a delete of this stack, or the stack
    is gone; ``False`` when it did not, so the stack is whole and uses its slot and secret;
    ``None`` until the job says. A restart can keep it ``None`` for good: then either may be.
    ``cluster``: the Aurora DSQL cluster the stack writes to, as the operator saw it."""
    captured = dict(captured or {})
    return {
        "stack": stack,
        "cluster": cluster,
        "region": region,
        "role_arn": role_arn,
        "profile": profile,
        "source": list(source) if source is not None else None,
        "require_tls": require_tls,
        "submitted_at": submitted_at or datetime.now(timezone.utc).isoformat(),
        "submitted": submitted,
        "captured": captured,
        "slot": captured.get("EngineType") == "postgres",
        "slot_reused": slot_reused,
        "secret": secret and app_owns_source_secret(stack, captured),
        "retained": [],
    }


def cleanup_slot_names(record: dict) -> "tuple[str, str]":
    """The record's ``(slot, publication)``: the deployed names, else the stack's."""
    captured = record.get("captured") or {}
    stack = record["stack"]
    return (
        captured.get("PgSlotName") or cdc_pg_slot.pg_slot_name(stack),
        captured.get("PgPublicationName") or cdc_pg_slot.pg_publication_name(stack),
    )


def cleanup_source(record: dict) -> Optional[CdcSource]:
    """The source the record's slot is on: the stack's, else the one the session had when it
    submitted the delete. ``None`` when neither is known."""
    source = cdc_stack_source(record.get("captured"))
    if source is None and record.get("source"):
        host, port, database = record["source"]
        source = CdcSource(None, host or "", port, database or "")
    return source


def slot_is_left(record: dict) -> bool:
    """Whether the slot is still to drop. One that a newer Full Load created again is not."""
    return bool(record.get("slot") and not record.get("slot_reused"))


def set_aside_slot(record: dict, host: str) -> None:
    """Make ``record`` one of its slot on ``host`` alone, under a name of its own: its stack
    name is used for another source now, whose stack and secret Finish cleanup must not touch.
    The banner keeps naming the slot, with the statements to drop it by hand."""
    slot, publication = cleanup_slot_names(record)
    record.update(
        stack=f"{record['stack']} ({host})",
        captured={
            **(record.get("captured") or {}),
            "PgSlotName": slot,
            "PgPublicationName": publication,
        },
        secret=False,
        submitted=True,
        by_hand=True,
    )


def set_aside_retained(record: dict) -> dict:
    """A record of the resources ``record``'s stack left in the account, under a name of its
    own: they bill until the operator deletes them, whatever its stack name is used for next."""
    return {
        **record,
        "stack": f"{record['stack']} (earlier delete)",
        "slot": False,
        "secret": False,
        "finishing": False,
        "submitted": True,
        "by_hand": True,
    }


def resume_statuses(record: dict) -> "tuple[str, ...]":
    """The statuses in which finishing the record may still delete the stack: only those of
    a delete already begun, and none for a slot no stack ever used."""
    return () if record.get("slot_only") else ("DELETE_IN_PROGRESS", "DELETE_FAILED")


def cleanup_is_open(record: "Optional[dict]") -> bool:
    """Whether anything of the record is still to clean up."""
    return bool(
        record and (slot_is_left(record) or record.get("secret") or record.get("retained"))
    )


def cleanup_can_finish(record: dict) -> bool:
    """Whether the app has what it needs to finish the record. A retained resource is for
    the operator, and so is everything of a stack that was gone before it was read."""
    return bool(
        record.get("captured")
        and not record.get("by_hand")
        and (slot_is_left(record) or record.get("secret"))
    )


def cleanup_left(record: dict) -> "list[str]":
    """One entry per thing left: what it is, what it costs, how to remove it by hand. Of a
    stack whose delete never started, the slot and the secret are in use, not left."""
    left = []
    slot, publication = cleanup_slot_names(record)
    submitted = record.get("submitted") is not False
    if submitted and not record.get("captured") and not record.get("slot_reused"):
        # Gone before anything was read from it: which source it had is not known.
        left.append(
            f"If '{record['stack']}' read a PostgreSQL source, the replication slot "
            f"'{slot}' may still be there and keep holding WAL. To drop it, run on that "
            "source: " + cdc_pg_slot.manual_drop_sql(slot, publication)
        )
    if submitted and slot_is_left(record):
        host = (record.get("captured") or {}).get("SourceDbHostname")
        left.append(
            f"The replication slot '{slot}' and its publication may still be on the "
            f"PostgreSQL source{f' ({host})' if host else ''}. The slot keeps holding WAL, "
            "which can fill the source's disk. To drop them yourself, run on the source: "
            + cdc_pg_slot.manual_drop_sql(slot, publication)
        )
    if submitted and record.get("secret"):
        left.append(
            f"The secret '{cdc_source_secret_name(record['stack'])}' may still be in AWS "
            "Secrets Manager with the source user name and password. Delete it there if no "
            "other deployment uses it."
        )
    retained = record.get("retained") or []
    if retained:
        left.append(
            f"CloudFormation could not delete {describe_retained_resources(retained)}. No "
            "stack owns this any more: delete it in the AWS console."
            + (
                " MSK and NAT resources keep billing until you do."
                if any(r.get("type") in BILLED_RESOURCE_TYPES for r in retained)
                else ""
            )
        )
    return left
