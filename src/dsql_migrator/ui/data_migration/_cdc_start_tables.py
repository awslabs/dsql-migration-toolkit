# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""May CDC start over these target tables now?

The rest of Start CDC looks at this session's own Full Load. Two things happen outside it:
another browser session can load the same tables, and Schema Conversion can drop and re-create
them (Replace). CDC over such a table writes only the changes since its start point, so every
row that was there before is missing, and no load can fill the table while CDC runs.

Everything here reads the memory of this process: no AWS call and no database.
"""

from __future__ import annotations

from collections.abc import Iterable
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Optional

from dsql_migrator.ui.cdc_dlq_gate import bounded_table_names
from dsql_migrator.ui.data_migration._live_loads import last_rewrites, tables_in_use
from dsql_migrator.ui.data_migration._models import MigrationType, _utc


@dataclass(frozen=True)
class CdcTablesHold:
    """What the page says about the tables that CDC would write to. ``info``: wait for a job
    that runs. ``error``: a table must be loaded first. ``warning``: a table can be empty, and
    only the operator knows; it holds nothing but a start without them."""

    tone: str
    header: str
    body: str

    @property
    def blocks(self) -> bool:
        return self.tone != "warning"


# Of a table that its load never reached: earlier than every time that is known.
_BEFORE_ALL = datetime.min.replace(tzinfo=timezone.utc)


def _not_loaded_since_emptied(
    names: "list[str]", *, state, noted, rewrites, chunks, cdc_only: bool
) -> "list[str]":
    """The tables of ``names`` that were dropped and re-created with no complete load since.

    ``noted``: when this session's own Replace ran on a table, which its saved session keeps.
    ``rewrites``: what the jobs of every session did, which only this process knows. For CDC
    only, also a table that this session's own load did not finish: nothing else asks about it
    there. What was there at the last Start CDC is not asked about again: that start filled the
    table, or the operator confirmed that it was loaded, and CDC has written to it since."""
    started = getattr(state, "cdc_last_start_at", None) or getattr(
        state, "cdc_ops_window_start", None
    )
    left = []
    for name in names:
        chunk, rewrite = chunks.get(name), rewrites.get(name)
        ended = getattr(chunk, "finished_at", None)
        done = getattr(chunk, "status", None) == "DONE"
        emptied = [noted[name]] if name in noted else []
        filled = [ended] if done and ended is not None else []
        if rewrite is not None:
            (filled if rewrite.loaded else emptied).append(rewrite.at)
        if cdc_only and chunk is not None and not done:
            emptied.append(ended or chunk.started_at or _BEFORE_ALL)
        if started is not None:
            filled.append(started)
        if emptied and (not filled or max(map(_utc, emptied)) > max(map(_utc, filled))):
            left.append(name)
    return left


def cdc_tables_hold(
    migration_state,
    job_manager,
    session,
    captured: "Iterable[str]",
    *,
    job,
    recopied: bool,
) -> Optional[CdcTablesHold]:
    """Why CDC must not start over the ``captured`` tables now, or what to check first.

    ``job``: this session's Full Load. ``recopied``: this start copies every table again, so
    an empty one is filled."""
    names = list(dict.fromkeys(captured))
    in_use = tables_in_use(
        job_manager,
        session,
        names,
        own_job_id=getattr(migration_state, "job_id", None),
        before_cdc=True,
    )
    if in_use is not None:
        return CdcTablesHold("info", in_use.header, in_use.text)
    if recopied:
        return None
    validation = getattr(migration_state, "validation_state_provider", None)
    validation = validation() if callable(validation) else None
    chunks = {c.chunk_id: c for c in getattr(job, "chunks", None) or ()}
    cdc_only = getattr(migration_state, "migration_type", None) is MigrationType.CDC_ONLY
    empty = _not_loaded_since_emptied(
        names,
        state=migration_state,
        noted=getattr(validation, "tables_recreated_at", None) or {},
        rewrites=last_rewrites(job_manager, session, names),
        chunks=chunks,
        cdc_only=cdc_only,
    )
    # CDC only has no Full Load step, and a record that is gone proves nothing: the operator
    # can have loaded the table by other means.
    unknown = empty if cdc_only else [name for name in empty if name not in chunks]
    to_load = [name for name in empty if name not in unknown]
    if to_load:
        one = len(to_load) == 1
        return CdcTablesHold(
            "error",
            "Reload the re-created tables first",
            f"{bounded_table_names(to_load)} {'was' if one else 'were'} dropped and re-created "
            f"after {'its' if one else 'their'} last complete load, by Replace in Schema "
            f"Conversion or by a load that did not finish, so {'it' if one else 'they'} can be "
            f"empty. Reload {'it' if one else 'them'} on the Full Load step, then start CDC.",
        )
    if unknown:
        one = len(unknown) == 1
        return CdcTablesHold(
            "warning",
            "Check that these tables are loaded",
            "Replace in Schema Conversion, or a load that did not finish, can have left "
            f"{bounded_table_names(unknown)} empty or half loaded. CDC writes only new changes: "
            "the rows that the source already has stay missing. Start CDC only if you have "
            f"loaded {'this table' if one else 'these tables'} since."
            + (
                f" To load {'it' if one else 'them'} with this tool, run Full load + CDC instead."
                if cdc_only
                else ""
            ),
        )
    return None


__all__ = ["CdcTablesHold", "cdc_tables_hold"]
