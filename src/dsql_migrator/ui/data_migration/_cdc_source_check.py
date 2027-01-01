# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Which source database a CDC stack reads and which Aurora DSQL cluster it writes to,
against the ones this session is connected to.

A cdc-stack's source (host, port, engine, PostgreSQL database) is fixed when its
infrastructure is deployed, and Start CDC sends none of it. A session connected to another
source could therefore start, or attach to, a pipeline that streams the wrong database into
the target. Everything here is judged from stack parameters a describe already returned: no
AWS or database call (:func:`is_same_source` alone looks up host names).

A different engine, port or PostgreSQL database is another source. A different host name
alone may not be (writer and cluster endpoint, CNAME, IP address), so that one the operator
can confirm. A value either side does not know never blocks.

The default stack name is the same in every copy of the app, so the stack with this session's
name can be another migration's. One that writes to another cluster is: it is not this
session's CDC, and nothing here starts, stops, deletes or deploys over it. Start over can,
because there the operator picks it out of a list that says whose it is.

Two rules, by what an answer can do. What is SHOWN asks :func:`stack_of_another_cluster`,
which waits for a tested target: a mistyped endpoint must not take the session's own running
CDC off the screen. What ACTS on a stack, or is kept after it was read (a step that is done, a
table selection), asks :func:`stack_writes_elsewhere`, which does not wait: it cannot be taken
back, and a test of the connection settles it in seconds.
"""

from __future__ import annotations

import socket
from typing import Mapping, NamedTuple, Optional

from dsql_migrator.core.activity_log import ActivityStatus
from dsql_migrator.core.cdc import (
    CDC_DEFAULT_STACK_NAME,
    CDC_STACK_NAME_PREFIX,
    build_cdc_stack_name,
)
from dsql_migrator.core.dsql_metadata import other_dsql_cluster, parse_dsql_cluster_id
from dsql_migrator.core.models import SourceType
from dsql_migrator.ui.data_migration._cdc_log import _log_cdc_event
from dsql_migrator.ui.design import inline_hint, render_notice

SAME_SOURCE_LABEL = "Both names are the same database"

_ENGINE_LABEL = {SourceType.MYSQL: "MySQL", SourceType.POSTGRES: "PostgreSQL"}


class CdcSource(NamedTuple):
    """A source database's identity; ``None`` or ``""`` is a value that is not known."""

    engine: Optional[SourceType]
    host: str
    port: Optional[int]
    database: str = ""
    # A stack's only: the secret its connector logs in with (the name, never a value).
    secret: str = ""

    @property
    def label(self) -> str:
        name = f"{self.host}:{self.port}" if self.port else self.host
        if self.engine is SourceType.POSTGRES and self.database:
            name = f"{name}, database {self.database}"
        engine = _ENGINE_LABEL.get(self.engine)
        return f"{engine} {name}" if engine else name


class CdcSourceBlock(NamedTuple):
    """Why a stack cannot be started or attached here. ``confirmable``: only the host name
    differs, so the operator can say that both names are one database."""

    header: str
    body: str
    confirmable: bool


def _engine(value: object) -> Optional[SourceType]:
    try:
        return SourceType(value)
    except ValueError:
        return None


def _port(value: object) -> Optional[int]:
    try:
        return int(value)  # type: ignore[call-overload]
    except (TypeError, ValueError):
        return None


def _host_key(host: str) -> str:
    return host.strip().rstrip(".").lower()


def same_host(one: str, other: str) -> bool:
    """Whether two host names are the same name (DNS names are case-insensitive)."""
    return _host_key(one) == _host_key(other)


def cdc_stack_source(stack_params: "Optional[Mapping[str, str]]") -> Optional[CdcSource]:
    """The source a described cdc-stack reads, or ``None`` when its parameters do not say."""
    params = stack_params or {}
    host = str(params.get("SourceDbHostname") or "").strip()
    if not host:
        return None
    return CdcSource(
        engine=_engine(params.get("EngineType")),
        host=host,
        port=_port(params.get("SourceDbPort")),
        database=str(params.get("PgDatabaseName") or "").strip(),
        secret=str(params.get("SourceSecretName") or "").strip(),
    )


def session_cdc_source(source_config) -> Optional[CdcSource]:
    """The source this session is connected to, or ``None`` without a connection."""
    host = str(getattr(source_config, "host", None) or "").strip()
    if not host:
        return None
    return CdcSource(
        engine=_engine(getattr(source_config, "source_type", None)),
        host=host,
        port=_port(getattr(source_config, "port", None)),
        database=str(getattr(source_config, "database", None) or "").strip(),
    )


# The PostgreSQL connector puts the database name in its connection URL as it is. There these
# characters are not part of a name: the connector asks for another database, or cannot connect.
_NOT_IN_A_URL = "?%$+/\\"
DATABASE_NAME_HEADER = "CDC cannot read a database with this name"


def cdc_database_name_refusal(source: Optional[CdcSource]) -> Optional[str]:
    """Why CDC cannot read the PostgreSQL database that ``source`` names; ``None`` when it can.
    MySQL CDC reads the whole server, so its database is not used."""
    if source is None or source.engine is SourceType.MYSQL:
        return None
    if not set(_NOT_IN_A_URL) & set(source.database):
        return None
    return (
        "CDC cannot read a PostgreSQL database whose name contains one of these characters: "
        f"{' '.join(_NOT_IN_A_URL)} (this one is '{source.database}'). Correct the name on the "
        "Connect step, or migrate the database with Full load only."
    )


def cdc_source_difference(
    stack: Optional[CdcSource], session: Optional[CdcSource]
) -> Optional[str]:
    """``"source"`` (another database for certain), ``"host"`` (only the host name differs)
    or ``None`` (the same, or not known)."""
    if stack is None or session is None:
        return None

    def _differ(one, other) -> bool:
        return bool(one) and bool(other) and one != other

    if _differ(stack.engine, session.engine) or _differ(stack.port, session.port):
        return "source"
    if stack.engine is SourceType.POSTGRES and _differ(stack.database, session.database):
        return "source"
    return None if same_host(stack.host, session.host) else "host"


def _addresses(source: CdcSource) -> set:
    try:
        found = socket.getaddrinfo(source.host, source.port, type=socket.SOCK_STREAM)
    except (OSError, UnicodeError):
        return set()
    return {info[4][0] for info in found}


def is_same_source(one: Optional[CdcSource], other: Optional[CdcSource]) -> bool:
    """Whether two sources are one database, or may be (a side that is not known). Two host
    names are when they resolve to a common address: this looks them up, so never call it on
    the event loop."""
    difference = cdc_source_difference(one, other)
    if difference == "host":
        return bool(_addresses(one) & _addresses(other))  # type: ignore[arg-type]
    return difference is None


def _confirmation(stack_name: str, stack: CdcSource, session: CdcSource) -> tuple:
    return (stack_name, _host_key(stack.host), _host_key(session.host))


def cdc_source_block(
    migration_state,
    stack_name: str,
    stack: Optional[CdcSource],
    source_config,
    *,
    attach: bool = False,
) -> Optional[CdcSourceBlock]:
    """Why ``stack_name``, which reads ``stack``, must not stream for the source
    ``source_config`` names; ``None`` when it may. ``attach``: worded for a stack this
    session could attach to, not for its own."""
    session = session_cdc_source(source_config)
    difference = cdc_source_difference(stack, session)
    if difference is None:
        return None
    if difference == "source":
        if attach:
            return CdcSourceBlock(
                f"{stack_name} reads a different source database",
                f"It reads {stack.label}. This session is connected to {session.label}, so "
                "this stack cannot be attached here. Deploy a separate CDC pipeline for this "
                "session's source on the CDC step. To use this stack instead, connect to its "
                "source on the Connect step.",
                False,
            )
        return CdcSourceBlock(
            "This CDC infrastructure reads a different source database",
            f"'{stack_name}' reads {stack.label}. This session is connected to "
            f"{session.label}. This pipeline would write the other database's changes to "
            "Aurora DSQL, and never the changes of this session's source, so Start CDC is "
            "blocked. To use this pipeline, connect to its source on the Connect step. To "
            "keep this session's source, use another CDC stack name and deploy a second "
            "pipeline. You can also delete this CDC infrastructure and deploy it again, if no "
            "other migration uses it.",
            False,
        )
    confirmed = getattr(migration_state, "cdc_confirmed_source_hosts", None) or ()
    if _confirmation(stack_name, stack, session) in confirmed:
        return None
    names = (
        f"reads {stack.host}. This session is connected to {session.host}. One database can "
        "have several host names, for example the writer and the cluster endpoint of an Aurora "
        "cluster. If both names are the same database, confirm it on this step"
    )
    if attach:
        return CdcSourceBlock(
            f"Check which source database {stack_name} reads",
            f"It {names}, then attach the stack. If they are different databases, deploy a "
            "separate CDC pipeline for this session's source on the CDC step.",
            True,
        )
    return CdcSourceBlock(
        "Check that this CDC infrastructure reads your source database",
        f"'{stack_name}' {names}. If they are different databases, this pipeline would write "
        "the other one's changes to Aurora DSQL: connect to its source on the Connect step, or "
        "use another CDC stack name and deploy a second pipeline.",
        True,
    )


def own_cdc_source_block(migration_state, session) -> Optional[CdcSourceBlock]:
    """:func:`cdc_source_block` for the stack this session targets, from the last probe."""
    return cdc_source_block(
        migration_state,
        getattr(migration_state, "cdc_stack_name", CDC_DEFAULT_STACK_NAME),
        getattr(migration_state, "cdc_deployed_source", None),
        getattr(session, "source_config", None),
    )


def attach_cdc_source_block(migration_state, session, name: str) -> Optional[CdcSourceBlock]:
    """Why the attach candidate ``name`` may not be attached, from the last probe: it writes to
    another cluster, or :func:`cdc_source_block`."""
    other = stack_of_another_cluster(migration_state, session, name)
    if other is not None:
        return CdcSourceBlock(
            f"{name} belongs to another migration",
            f"It writes to the Aurora DSQL cluster {other}, not to the one this session is "
            "connected to, so it cannot be attached here.",
            False,
        )
    untested = _untested_target_block(migration_state, session, name)
    if untested is not None:
        return CdcSourceBlock(*untested, False)
    sources = getattr(migration_state, "cdc_other_stack_sources", None) or {}
    return cdc_source_block(
        migration_state, name, sources.get(name), getattr(session, "source_config", None),
        attach=True,
    )


def _target_endpoint(migration_state, session) -> str:
    session = session if session is not None else getattr(migration_state, "_session", None)
    return getattr(getattr(session, "target_config", None), "cluster_endpoint", None) or ""


def cluster_of_another_migration(session, arn: object) -> Optional[str]:
    """The id of the Aurora DSQL cluster ``arn``, when it is certainly not the one this session
    is connected to; else ``None``. Pure.

    Only a connection that was tested counts, as for Start over: a mistyped endpoint must not
    take this session's own running CDC away from it."""
    if not getattr(session, "target_verified", False):
        return None
    target = getattr(session, "target_config", None)
    return other_dsql_cluster(arn, getattr(target, "cluster_endpoint", None))


def _stack_cluster_arn(migration_state, name: Optional[str]) -> Optional[str]:
    """The ``DsqlClusterArn`` of the cdc-stack ``name`` (by default the one this session
    targets), by its last describe."""
    arns = getattr(migration_state, "cdc_stack_cluster_arns", None) or {}
    return arns.get(name or getattr(migration_state, "cdc_stack_name", CDC_DEFAULT_STACK_NAME))


def stack_of_another_cluster(
    migration_state, session=None, name: Optional[str] = None
) -> Optional[str]:
    """:func:`cluster_of_another_migration` for the cdc-stack ``name`` (by default the one this
    session targets), by its last describe. What is shown asks this. Pure."""
    session = session if session is not None else getattr(migration_state, "_session", None)
    return cluster_of_another_migration(session, _stack_cluster_arn(migration_state, name))


def stack_writes_elsewhere(
    migration_state, session=None, name: Optional[str] = None
) -> Optional[str]:
    """The id of the Aurora DSQL cluster that the cdc-stack ``name`` writes to, when it is not
    the one this session's endpoint names, tested or not; else ``None``. Every action on a stack
    and everything that is kept of it asks this. Pure."""
    return other_dsql_cluster(
        _stack_cluster_arn(migration_state, name), _target_endpoint(migration_state, session)
    )


def cdc_stack_unread(migration_state) -> bool:
    """Whether the recorded phase "absent" is not about the stack that has this session's name
    now: that stack was described while the session was connected to another cluster, or had
    another stack name, and nothing was kept of it. ``cdc_stack_phase_checked`` is then
    ``False``. Pure."""
    arns = getattr(migration_state, "cdc_stack_cluster_arns", None) or {}
    return (
        getattr(migration_state, "cdc_stack_phase", None) == "absent"
        and getattr(migration_state, "cdc_stack_name", None) in arns
        and stack_of_another_cluster(migration_state) is None
    )


def another_cluster_block(
    migration_state, session=None, *, other: Optional[str] = None
) -> "Optional[tuple[str, str]]":
    """``(header, body)`` while the stack this session targets is another migration's, else
    ``None``. ``other``: the cluster a describe of this moment found."""
    other = other or stack_of_another_cluster(migration_state, session)
    if other is None:
        return None
    name = getattr(migration_state, "cdc_stack_name", CDC_DEFAULT_STACK_NAME)
    connected = parse_dsql_cluster_id(_target_endpoint(migration_state, session))
    return (
        f"The CDC stack {name} belongs to another migration",
        f"It writes to the Aurora DSQL cluster {other}. This session is connected to "
        f"{connected}, so the app does not start, stop, change or delete that stack here. To "
        "run CDC for this session, enter another CDC stack name on the CDC step, then deploy "
        f"its infrastructure. To work with {name}, connect to its cluster on the Connect step.",
    )


def _untested_target_block(
    migration_state, session=None, name: Optional[str] = None
) -> "Optional[tuple[str, str]]":
    """``(header, body)`` while the cdc-stack ``name`` can be another migration's: it writes to
    another cluster than a target that is not tested. ``None`` also once it certainly is."""
    other = stack_writes_elsewhere(migration_state, session, name)
    if other is None or stack_of_another_cluster(migration_state, session, name) is not None:
        return None
    name = name or getattr(migration_state, "cdc_stack_name", CDC_DEFAULT_STACK_NAME)
    return (
        f"Test the target connection first: the CDC stack {name} writes to another cluster",
        f"It writes to the Aurora DSQL cluster {other}. The target of this session is "
        f"{parse_dsql_cluster_id(_target_endpoint(migration_state, session))}, and that "
        "connection is not tested. Test it on the Connect step, then try again.",
    )


def stack_click_block(migration_state, session=None) -> "Optional[tuple[str, str]]":
    """``(header, body)`` while no click may act on the stack this session targets, else
    ``None``: it is another migration's, or it can be, because it writes to another cluster
    than a target that was not tested. A test of the connection tells which. Until then the
    stack is shown as this session's, but a pipeline that was stopped or deleted cannot be
    taken back. Pure."""
    return another_cluster_block(migration_state, session) or _untested_target_block(
        migration_state, session
    )


def render_stack_of_another_cluster(ui, migration_state, session, refresh) -> bool:
    """Say that this session's stack name is another migration's, with the field for another
    name; whether it is."""
    block = another_cluster_block(migration_state, session)
    if block is None:
        return False
    render_notice(ui, tone="warning", header=block[0], body=block[1])
    _render_other_stack_name(ui, migration_state, refresh)
    return True


def _render_confirm(ui, migration_state, session, refresh, name: str, stack: CdcSource) -> None:
    current = session_cdc_source(getattr(session, "source_config", None))

    def _confirm() -> None:
        migration_state.confirm_cdc_source_hosts(_confirmation(name, stack, current))
        _log_cdc_event(
            "source host names confirmed",
            status=ActivityStatus.INFO,
            detail=(
                f"stack {name} reads {stack.host}; confirmed as the same database as "
                f"{current.host}"
            ),
        )
        refresh()

    ui.button(SAME_SOURCE_LABEL, on_click=_confirm, icon="check").props(
        "outline size=sm color=primary"
    )


def _render_other_stack_name(ui, migration_state, refresh) -> None:
    """The way out for a session whose stack name another pipeline already uses: the deploy
    form, where the name is otherwise typed, does not render while that stack exists."""
    with ui.row().classes("items-center gap-2 w-full"):
        field = ui.input(label="Another CDC stack name", placeholder="orders").props(
            f'prefix="{CDC_STACK_NAME_PREFIX}" dense'
        ).classes("text-sm")

        def _use() -> None:
            name = build_cdc_stack_name((field.value or "").strip())
            if name is None or name == getattr(migration_state, "cdc_stack_name", None):
                ui.notify(
                    "Enter a new CDC stack name suffix: letters, digits and hyphens only "
                    "(e.g. 'orders' -> dsql-cdc-orders).",
                    type="warning", position="top",
                )
                return
            # Points the session at the new name and probes it again; the other stack is
            # left as it is.
            if migration_state.adopt_cdc_stack(name):
                refresh()

        ui.button("Use this name", on_click=_use).props("outline size=sm color=primary")


def render_own_cdc_source(ui, migration_state, session, refresh) -> Optional[CdcSourceBlock]:
    """Show the source this session's stack reads, and what to do when it is not (or may not
    be) the session's. Returns the block, or ``None``."""
    stack = getattr(migration_state, "cdc_deployed_source", None)
    if stack is None:
        return None
    inline_hint(ui, f"Source of this pipeline: {stack.label}")
    block = own_cdc_source_block(migration_state, session)
    if block is None:
        return None
    render_notice(
        ui,
        tone="warning" if block.confirmable else "error",
        header=block.header,
        body=block.body,
    )
    if block.confirmable:
        name = getattr(migration_state, "cdc_stack_name", CDC_DEFAULT_STACK_NAME)
        _render_confirm(ui, migration_state, session, refresh, name, stack)
    _render_other_stack_name(ui, migration_state, refresh)
    return block


def split_attachable_by_source(
    ui, migration_state, session, stacks, refresh
) -> "tuple[list[tuple[str, str]], list[str]]":
    """``(stacks that may be attached, names withheld)``, with one notice per withheld stack.
    Another migration's pipeline in the account is a normal state, hence ``info``."""
    offered: "list[tuple[str, str]]" = []
    withheld: "list[str]" = []
    for name, status in stacks:
        block = attach_cdc_source_block(migration_state, session, name)
        if block is None:
            offered.append((name, status))
            continue
        withheld.append(name)
        render_notice(ui, tone="info", header=block.header, body=block.body)
        if block.confirmable:
            _render_confirm(
                ui, migration_state, session, refresh, name,
                migration_state.cdc_other_stack_sources[name],
            )
    return offered, withheld
