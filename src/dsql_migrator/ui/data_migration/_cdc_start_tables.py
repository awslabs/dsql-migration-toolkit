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
from typing import Optional

from dsql_migrator.ui.cdc_dlq_gate import bounded_table_names
from dsql_migrator.ui.data_migration._live_loads import tables_in_use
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


def _loaded_since(chunk, when) -> bool:
    finished = getattr(chunk, "finished_at", None)
    return (
        getattr(chunk, "status", None) == "DONE"
        and finished is not None
        and _utc(finished) > _utc(when)
    )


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
        job_manager, session, names, own_job_id=getattr(migration_state, "job_id", None)
    )
    if in_use is not None:
        return CdcTablesHold("info", in_use.header, in_use.text)
    validation = getattr(migration_state, "validation_state_provider", None)
    validation = validation() if callable(validation) else None
    recreated_at = getattr(validation, "tables_recreated_at", None) or {}
    if recopied or not recreated_at:
        return None
    chunks = {c.chunk_id: c for c in getattr(job, "chunks", None) or ()}
    empty = [
        name for name in names
        if name in recreated_at and not _loaded_since(chunks.get(name), recreated_at[name])
    ]
    # CDC only has no Full Load step, and a record that is gone proves nothing: the operator
    # can have loaded the table by other means.
    unknown = (
        empty
        if getattr(migration_state, "migration_type", None) is MigrationType.CDC_ONLY
        else [name for name in empty if name not in chunks]
    )
    to_load = [name for name in empty if name not in unknown]
    if to_load:
        one = len(to_load) == 1
        return CdcTablesHold(
            "error",
            "Reload the re-created tables first",
            f"Schema Conversion ran Replace on {bounded_table_names(to_load)} after "
            f"{'its' if one else 'their'} last load, so {'it' if one else 'they'} can be "
            f"empty. Reload {'it' if one else 'them'} on the Full Load step, then start CDC.",
        )
    if unknown:
        return CdcTablesHold(
            "warning",
            "Check that the re-created tables are loaded",
            f"Schema Conversion ran Replace on {bounded_table_names(unknown)}, and the tool "
            "has no record of a load since. CDC writes only new changes: the rows that the "
            "source already has stay missing. Start CDC only if you have loaded "
            f"{'this table' if len(unknown) == 1 else 'these tables'} since.",
        )
    return None


__all__ = ["CdcTablesHold", "cdc_tables_hold"]
