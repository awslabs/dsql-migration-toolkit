# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Does a CDC pipeline in this account write to these target tables now?

A session knows the pipeline it started. A new session, a second operator, or one that lost
its history does not, so a Full Load or a schema REPLACE there would drop and reload tables a
live sink writes to: the sink dead-letters what it cannot apply, with no replay, and a row the
source deletes during the copy can come back. :func:`read_cdc_writers` asks CloudFormation at
the action itself.

The read is advice from outside this session: it writes nothing to the session's state (the
CDC discovery alone does), and a failed read never blocks -- a Full load only user may not have
the CloudFormation permission at all.
"""

from __future__ import annotations

import logging
import threading
from dataclasses import dataclass, replace
from typing import Optional, Sequence

from dsql_migrator.core.cdc_stack_deployer import undo_update_command
from dsql_migrator.core.dsql_metadata import parse_dsql_cluster_id
from dsql_migrator.ui.cdc_dlq_gate import bounded_table_names
from dsql_migrator.ui.data_migration._cdc_source_check import (
    CdcSource,
    cdc_source_block,
    cdc_stack_source,
)
from dsql_migrator.ui.data_migration._cdc_status import (
    cdc_attach_scope_mismatch,
    cdc_attach_scope_tables,
    cdc_stack_tables,
    cdc_stack_writes_to,
)
from dsql_migrator.ui.data_migration._models import MigrationType, _CDC_MIGRATION_TYPES
from dsql_migrator.ui.design import inline_hint, render_notice

_LOGGER = logging.getLogger(__name__)

# The whole read: without a network path to CloudFormation one request alone waits minutes,
# and the operator waits for this one at a click.
READ_TIMEOUT_SECONDS = 10.0

# The listed statuses of a stack that can be writing (see cdc_stack_writes_to); any other --
# a create, a delete -- needs no describe.
_CAN_WRITE_STATUSES = frozenset(
    {
        "CREATE_COMPLETE",
        "UPDATE_COMPLETE",
        "UPDATE_ROLLBACK_COMPLETE",
        "IMPORT_COMPLETE",
        "UPDATE_IN_PROGRESS",
        "UPDATE_COMPLETE_CLEANUP_IN_PROGRESS",
        "UPDATE_ROLLBACK_COMPLETE_CLEANUP_IN_PROGRESS",
        "UPDATE_ROLLBACK_IN_PROGRESS",
        "UPDATE_ROLLBACK_FAILED",
        "UPDATE_FAILED",
    }
)

CDC_WRITERS_HEADER = "A CDC pipeline is writing to these tables now"
_UNREAD = (
    "The tool could not check whether a running CDC pipeline writes to these tables: it could "
    "not read the CloudFormation stacks in this Region, or the last update of a CDC stack there "
    "failed. If you do not use CDC on this cluster, continue. Otherwise, make sure CDC is "
    "stopped first."
)


@dataclass(frozen=True)
class CdcWriter:
    """A cdc-stack that writes to this target now, and which of the asked tables it writes.
    ``no_attach`` is why this session cannot attach it, or ``None``; ``ask_source``: its
    source has another host name, which the operator confirms first; ``undo``: the command
    that undoes its failed update, which comes before a Stop, and ``rolling_back``: that is
    running now. Built by :func:`cdc_writer`."""

    stack: str
    tables: "tuple[str, ...]"
    source: Optional[CdcSource] = None
    no_attach: Optional[str] = None
    ask_source: bool = False
    undo: str = ""
    rolling_back: bool = False


@dataclass(frozen=True)
class CdcWriters:
    """The pipelines found. ``read_ok`` False: the stacks could not (all) be read, or one does
    not say whether it writes, so an empty ``found`` does not mean there is none."""

    found: "tuple[CdcWriter, ...]" = ()
    read_ok: bool = True

    def on(self, tables: "Sequence[str]") -> "tuple[CdcWriter, ...]":
        """The writers of ``tables`` (names as asked before), each with those tables only."""
        asked = set(tables)
        kept = (
            replace(w, tables=tuple(t for t in w.tables if t in asked)) for w in self.found
        )
        return tuple(w for w in kept if w.tables)


def cdc_writer(
    session,
    migration_state,
    stack: str,
    tables: "Sequence[str]",
    *,
    streamed: "Sequence[str]",
    source: Optional[CdcSource],
    status: Optional[str] = None,
) -> CdcWriter:
    """The :class:`CdcWriter` of ``stack``, judged by the checks of its Attach button:
    ``streamed`` is every table it captures, ``source`` the database it reads, ``status`` its
    CloudFormation status. This session's own stack needs no attach. Pure."""
    block = no_attach = None
    if stack != getattr(migration_state, "cdc_stack_name", None):
        block = cdc_source_block(
            migration_state, stack, source, getattr(session, "source_config", None),
            attach=True,
        )
        if block is not None and not block.confirmable:
            no_attach = "it reads a different source database"
        elif cdc_attach_scope_mismatch(streamed, cdc_attach_scope_tables(migration_state)):
            no_attach = "it does not stream every table that this session selected"
    return CdcWriter(
        stack, tuple(tables), source, no_attach,
        ask_source=block is not None and block.confirmable,
        undo=undo_update_command(
            status, stack, getattr(getattr(session, "target_config", None), "region", None)
        ),
        rolling_back=status == "UPDATE_ROLLBACK_IN_PROGRESS",
    )


def stack_reader(session, migration_state):
    """The CloudFormation reader (the seam the tests replace)."""
    from dsql_migrator.core.cdc_deployer import build_cdc_stack_deployer

    return build_cdc_stack_deployer(
        session.target_config.region,
        aws_profile=getattr(session, "aws_profile", None),
        assume_role_arn=getattr(migration_state, "cdc_deploy_role_arn", None),
    )


def _scan(session, migration_state, cluster_id: str, asked: "list[str]") -> CdcWriters:
    reader = stack_reader(session, migration_state)
    read_ok, stacks = reader.list_cdc_stacks_checked()
    names = [name for name, status in stacks if status in _CAN_WRITE_STATUSES]
    if not read_ok:
        # A role may describe the stacks it deploys without being allowed to list them.
        names = [getattr(migration_state, "cdc_stack_name", None)]
    found = []
    for name in filter(None, names):
        try:
            discovery = reader.describe_stack_or_none(name)
        except Exception as exc:  # noqa: BLE001 - one unreadable stack must not hide another
            _LOGGER.info("cdc-stack %s could not be read: %s", name, exc)
            read_ok = False
            continue
        writes = cdc_stack_writes_to(discovery, cluster_id)
        if not writes:
            read_ok = read_ok and writes is not None
            continue
        streamed = cdc_stack_tables(discovery.current_parameters)
        captured = {t.lower() for t in streamed}
        tables = tuple(t for t in asked if t.lower() in captured)
        if tables:
            found.append(cdc_writer(
                session, migration_state, name, tables, streamed=streamed,
                source=cdc_stack_source(discovery.current_parameters),
                status=discovery.stack_status,
            ))
    return CdcWriters(tuple(found), read_ok)


def read_cdc_writers(session, migration_state, tables: "Sequence[str]") -> CdcWriters:
    """BLOCKING (call off the event loop): the cdc-stacks that write to any of ``tables`` on
    the connected Aurora DSQL cluster now -- this session's own or any other's.

    One list and one describe per candidate stack (normally 0-2), within
    :data:`READ_TIMEOUT_SECONDS`. Never raises. No AWS call without a table or a target: no
    pipeline can be matched then."""
    target = getattr(session, "target_config", None)
    cluster_id = parse_dsql_cluster_id(getattr(target, "cluster_endpoint", None) or "")
    asked = [str(t) for t in tables or ()]
    if not asked or not cluster_id or not getattr(target, "region", None):
        return CdcWriters()
    result: "list[CdcWriters]" = []

    def _read() -> None:
        try:
            result.append(_scan(session, migration_state, cluster_id, asked))
        except Exception as exc:  # noqa: BLE001 - unknown never blocks
            _LOGGER.info("The cdc-stacks could not be read: %s", exc)

    worker = threading.Thread(target=_read, name="cdc-writers-read", daemon=True)
    worker.start()
    worker.join(READ_TIMEOUT_SECONDS)
    return result[0] if result else CdcWriters(read_ok=False)


def writers_text(writers: "Sequence[CdcWriter]") -> str:
    """What the pipelines found write, one sentence each."""
    return " ".join(
        f"{w.stack} is writing to {bounded_table_names(w.tables)} now." for w in writers
    )


def _to_attach(migration_state, writers: "Sequence[CdcWriter]") -> str:
    """The stacks among ``writers`` this session does not target but could, or ``""``."""
    own = getattr(migration_state, "cdc_stack_name", None)
    return bounded_table_names(
        [w.stack for w in writers if w.stack != own and w.no_attach is None]
    )


def writers_route(
    migration_state, writers: "Sequence[CdcWriter]", *, name_command: bool = True
) -> str:
    """How to stop them -- also for a session whose migration type has no CDC step, or that
    cannot attach one of them.

    A stack this session cannot attach is stopped from a new session: narrowing the selection
    here until it can be attached would lock this session to those tables, because an attached
    pipeline completes Data Migration. ``name_command`` False: the screen shows the command
    that undoes a failed update above this text."""
    stuck = bounded_table_names([w.stack for w in writers if w.undo])
    waiting = bounded_table_names([w.stack for w in writers if w.rolling_back])
    text = ""
    if stuck:
        text = f"First undo the failed update of {stuck}, " + (
            "with the command below. " if name_command else "as described above. "
        )
    if waiting:
        text += f"First wait until {waiting} is UPDATE_ROLLBACK_COMPLETE. "
    text += f"{'Then choose ' if text else ''}Stop CDC in the session that started it."
    if any(w.no_attach is None for w in writers):
        full_load_only = (
            getattr(migration_state, "migration_type", None) is MigrationType.FULL_LOAD_ONLY
        )
        attach = _to_attach(migration_state, writers)
        steps = []
        if full_load_only:
            steps.append("change the migration type to Full load + CDC in Data Migration")
        if attach and any(w.ask_source for w in writers if w.no_attach is None):
            steps.append("confirm that both source host names are the same database")
        if attach:
            steps.append(f"attach {attach}" + ("" if full_load_only else " in Data Migration"))
        steps.append("choose Stop CDC on the CDC step")
        joined = (
            steps[-1] if len(steps) == 1 else ", ".join(steps[:-1]) + f", and {steps[-1]}"
        )
        text += f" If you do not have that session, {joined}." + (
            " You can then change the type back." if full_load_only else ""
        )
    for w in writers:
        if w.no_attach is None:
            continue
        source = (
            f"to the source it reads ({w.source.label})" if w.source is not None
            else "to its source"
        )
        text += (
            f" This session cannot attach {w.stack}, because {w.no_attach}. If you do not "
            "have the session that started it, open this tool in a private browser window, "
            f"which starts a new session. There, connect {source} and to this target, run "
            f"Evaluation, choose Full load + CDC in Data Migration, attach {w.stack} without "
            "selecting tables, and choose Stop CDC on the CDC step."
        )
    if stuck and name_command:
        text += (
            " To undo a failed update, use AWS credentials that are allowed to update the "
            "stack, and wait until the stack is UPDATE_ROLLBACK_COMPLETE. "
            + " ".join(w.undo for w in writers if w.undo)
        )
    return text


def cdc_writers_refusal(
    session, migration_state, tables: "Sequence[str]", *, action: str = "this run loads"
) -> Optional[str]:
    """BLOCKING: :func:`read_cdc_writers` again on the job thread -- the refusal of a load (or
    of what else ``action`` does) of ``tables``, or ``None``. The first line alone names the
    stack and the way on: a job error keeps only that line."""
    writers = read_cdc_writers(session, migration_state, tables).found
    if not writers:
        return None
    stacks = bounded_table_names([w.stack for w in writers])
    first = (
        "choose Stop CDC in the session that started it, or in a new session that attaches it,"
        if any(w.no_attach for w in writers)
        else "attach it in Data Migration and choose Stop CDC"
        if _to_attach(migration_state, writers)
        else "choose Stop CDC on the CDC step"
    )
    if any(w.undo for w in writers):
        first = f"undo its failed update, then {first}"
    elif any(w.rolling_back for w in writers):
        first = f"wait until its failed update is undone, then {first}"
    return (
        f"The CDC pipeline {stacks} is writing to tables {action}: {first} first.\n"
        f"{writers_text(writers)} {writers_route(migration_state, writers)}"
    )


def render_writers_unread(ui, migration_state) -> None:
    """The line of a dialog whose read failed. Expected in a Full load only migration, whose
    role may have no CloudFormation access."""
    cdc = getattr(migration_state, "migration_type", None) in _CDC_MIGRATION_TYPES
    inline_hint(ui, _UNREAD, tone="warning" if cdc else "info")


def render_writing_banner(
    ui, migration_state, writer: CdcWriter, *, attachable: bool
) -> None:
    """Data Migration's notice that another session's pipeline writes to selected tables."""
    count = len(writer.tables)
    render_notice(
        ui,
        tone="warning",
        header=f"{writer.stack} is writing to {count} of the selected tables now",
        body=(
            f"{bounded_table_names(writer.tables)}. A Full Load of "
            f"{'these tables' if count != 1 else 'this table'} is blocked while CDC runs. "
            + (
                f"To load again, attach {writer.stack} below, then choose Stop CDC on the "
                "CDC step."
                if attachable
                else writers_route(migration_state, [writer], name_command=False)
            )
        ),
    )


__all__ = [
    "CDC_WRITERS_HEADER",
    "CdcWriter",
    "CdcWriters",
    "cdc_writer",
    "cdc_writers_refusal",
    "read_cdc_writers",
    "render_writers_unread",
    "render_writing_banner",
    "stack_reader",
    "writers_route",
    "writers_text",
]
