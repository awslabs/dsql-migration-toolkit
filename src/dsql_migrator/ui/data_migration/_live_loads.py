# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Does a job of this app write to these target tables now?

Every browser session of the app shares one job manager, but a session knows only the Full
Load it started. A second session could load, or drop and re-create, the tables a running load
was filling. A load and a schema REPLACE therefore name their target tables when they start
(:func:`target_writes`), and the job manager refuses a second one over any of them.
:func:`tables_in_use` asks the same question for the dialogs, before the operator confirms.

Everything here reads the memory of this process: no AWS call and no database.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Callable, Iterable, Optional

from dsql_migrator.core.dsql_metadata import parse_dsql_cluster_id
from dsql_migrator.core.job_manager import RunningWrites, TableRewrite, TargetWrites
from dsql_migrator.core.pg_names import pg_stored_table
from dsql_migrator.ui.cdc_dlq_gate import bounded_table_names
from dsql_migrator.ui.design import render_notice

# How often an open page looks for a load that another session started or ended.
_POLL_SECONDS = 5.0

_UNFINISHED_BEFORE_CDC = (
    "Wait until that load ends. A table that it does not finish must be loaded again before CDC "
    "starts."
)


@dataclass(frozen=True)
class TablesInUse:
    """Why the asked tables cannot be written now, for a notice (or its ``text`` for a toast)."""

    header: str
    text: str


def _target_of(session) -> str:
    endpoint = getattr(getattr(session, "target_config", None), "cluster_endpoint", None)
    return (parse_dsql_cluster_id(endpoint or "") or "").lower()


def target_writes(
    session, tables: "Iterable[str]", *, replaces: bool = False
) -> Optional[TargetWrites]:
    """What a job over ``tables`` tells the job manager it writes. ``None`` without a target
    or a table. Pure."""
    target, names = _target_of(session), frozenset(pg_stored_table(t) for t in tables)
    return TargetWrites(target, names, replaces) if target and names else None


def _running(job_manager, target: str, tables=None) -> "list[RunningWrites]":
    ask = getattr(job_manager, "running_writes", None)
    return ask(target, tables) if ask is not None and target else []


def last_rewrites(
    job_manager, session, tables: "Iterable[str]"
) -> "dict[str, TableRewrite]":
    """What the jobs of every session last did to ``tables`` on the connected cluster
    (``JobManager.last_rewrites``), by the names asked for. Memory only."""
    ask = getattr(job_manager, "last_rewrites", None)
    target, stored = _target_of(session), {name: pg_stored_table(name) for name in tables}
    found = ask(target, stored.values()) if ask is not None and target else {}
    return {name: found[key] for name, key in stored.items() if key in found}


def _since(when: datetime) -> str:
    today = when.date() == datetime.now(timezone.utc).date()
    return f"since {when:%H:%M} UTC" if today else f"since {when:%Y-%m-%d %H:%M} UTC"


def _of_these(count: int, asked: int) -> str:
    if asked == 1:
        return "this table"
    return "these tables" if count == asked else f"{count} of these tables"


def tables_in_use(
    job_manager,
    session,
    tables: "Iterable[str]",
    *,
    own_job_id: Optional[str],
    before_cdc: bool = False,
) -> Optional[TablesInUse]:
    """Why ``tables`` cannot be loaded or replaced on the connected cluster now, or ``None``.
    ``own_job_id``, ``before_cdc``: see :func:`in_use_by`. Memory only."""
    asked = list(tables)
    running = _running(
        job_manager, _target_of(session), [pg_stored_table(name) for name in asked]
    )
    if not running:
        return None
    return in_use_by(running, asked, own_job_id=own_job_id, before_cdc=before_cdc)


def in_use_by(
    running: "Iterable[RunningWrites]",
    tables: "Iterable[str]",
    *,
    own_job_id: Optional[str],
    before_cdc: bool = False,
) -> TablesInUse:
    """What the jobs in ``running`` do to ``tables``, and what to do about it. Pure.

    ``own_job_id`` is this session's own Full Load, which its owner can stop here. Two tabs
    of one browser are one session: the other tab can have started it. ``before_cdc``: it is
    Start CDC that waits. When the job ends, or is stopped, its tables can be empty or half
    loaded, so "then try again" would be wrong there."""
    asked = list(dict.fromkeys(tables))
    stored = {name: pg_stored_table(name) for name in asked}
    header, sentences = "", []
    for job in running:
        common = [name for name in asked if stored[name] in job.writes.tables]
        which = _of_these(len(common), len(asked))
        names, since = bounded_table_names(common), _since(job.since)
        if job.writes.replaces:
            title = "Schema Conversion is replacing these tables now"
            said = (
                f"Schema Conversion has been dropping and re-creating {which} {since}: "
                f"{names}."
            )
            then = (
                "Wait until it ends, then load the re-created tables before you start CDC."
                if before_cdc
                else "Wait until it ends, then try again."
            )
        elif job.stopping:
            title = "A stopped Full Load is still writing to these tables"
            said = f"A stopped Full Load is still writing its last rows to {which}: {names}."
            then = _UNFINISHED_BEFORE_CDC if before_cdc else "Try again in a minute."
        elif job.job_id == own_job_id:
            title = "The Full Load is writing to these tables now"
            said = f"The Full Load of this session has been loading {which} {since}: {names}."
            then = (
                _UNFINISHED_BEFORE_CDC
                if before_cdc
                else "Wait until it ends, or choose Stop Full Load in Data Migration. Then try "
                "again."
            )
        else:
            title = "Another browser session is loading these tables now"
            said = f"Another browser session has been loading {which} {since}: {names}."
            then = (
                _UNFINISHED_BEFORE_CDC
                if before_cdc
                else "Wait until that load ends, or choose Stop Full Load in that browser. "
                "Then try again."
            )
        header = header or title
        sentences.append(f"{said} {then}")
    return TablesInUse(header, " ".join(sentences))


def _size(job: RunningWrites) -> str:
    count = len(job.writes.tables)
    return f"{count} table{'' if count == 1 else 's'}, {int(job.progress_pct)}% done"


def running_load_text(job_manager, session) -> Optional[str]:
    """What a session without a Full Load of its own says about the loads other sessions run
    on the connected cluster, or ``None``. Memory only."""
    if not getattr(session, "target_verified", False):
        return None
    loads = [
        job for job in _running(job_manager, _target_of(session)) if not job.writes.replaces
    ]
    running = [job for job in loads if not job.stopping]
    if not running:
        return (
            f"A stopped Full Load is still writing its last rows: {_size(loads[0])}. It ends "
            "by itself."
            if loads
            else None
        )
    if len(running) == 1:
        return (
            f"A Full Load started in another browser is running: {_size(running[0])}. To "
            "follow it, open the app in that browser."
        )
    return (
        f"{len(running)} Full Loads started in other browsers are running: "
        f"{'; '.join(_size(job) for job in running)}. To follow them, open the app in those "
        "browsers."
    )


def render_running_load(ui, read: "Callable[[], Optional[str]]") -> None:
    """The notice of :func:`running_load_text`, kept current while the page is open.

    Only the notice changes, never the page around it: its text in place while it is shown."""
    shown: "dict[str, object]" = {"text": None, "label": None}

    def _notice() -> None:
        shown["text"] = text = read()
        if text is not None:
            _header, shown["label"] = render_notice(
                ui, tone="info", header="A Full Load is running on this cluster", body=text
            )

    notice = ui.refreshable(_notice)
    notice()

    def _look_again() -> None:
        text = read()
        if text == shown["text"]:
            return
        if text is None or shown["text"] is None:
            notice.refresh()
        else:
            shown["text"] = text
            shown["label"].set_text(text)

    ui.timer(_POLL_SECONDS, _look_again)


__all__ = [
    "TablesInUse",
    "in_use_by",
    "last_rewrites",
    "render_running_load",
    "running_load_text",
    "tables_in_use",
    "target_writes",
]
