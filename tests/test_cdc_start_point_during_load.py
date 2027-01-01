# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""The CDC start point card of a PostgreSQL source while the Full Load still runs."""

from __future__ import annotations

from datetime import datetime, timezone

import pytest

from dsql_migrator.core.models import (
    ColumnDef,
    MigrationJob,
    SourceInventory,
    TableDef,
    Watermark,
)
from dsql_migrator.ui.data_migration import _cdc_ui
from tests.test_cdc_restart_start_point import _CardUi
from tests.test_g27_cdc import _JM, _pg_session
from tests.test_g27_repair_cdc import _pg_never_started

NOT_FINISHED = "This Full Load did not finish"
RUNNING = "The Full Load is running"
INVENTORY = SourceInventory(tables=[TableDef(
    name="app.orders", primary_key=["id"],
    columns=[ColumnDef(name="id", mysql_type="bigint", nullable=False)],
)])
AFTER_IT = "CDC starts from the replication slot of this load and reads no table again"


def _job(status, *, slot="dsql_slot", watermark=True) -> MigrationJob:
    job = MigrationJob(job_id="fl-job", status=status)
    if watermark:
        job.watermark = Watermark(
            snapshot_timestamp=datetime(2026, 12, 1, tzinfo=timezone.utc),
            wal_lsn="3/AF012B8", slot_name=slot,
        )
    return job


def _texts(job, *, mode=None) -> str:
    state = _pg_never_started()
    if mode is not None:
        state.set_cdc_start_mode(mode)
    ui = _CardUi()
    _cdc_ui._render_cdc_source_config_card(
        ui, state, _JM(job), lambda: None, inventory=INVENTORY,
        migration_type=state.migration_type, session=_pg_session(),
    )
    return " ".join([*ui.texts, *ui.tooltips])


@pytest.mark.parametrize("status", ["PENDING", "RUNNING"])
@pytest.mark.parametrize("watermark", [True, False])  # False: its first seconds
def test_a_running_load_is_waited_for(status, watermark) -> None:
    texts = _texts(_job(status, watermark=watermark))
    assert RUNNING in texts and AFTER_IT in texts and "Waits for the Full Load" in texts
    assert NOT_FINISHED not in texts and "Ready" not in texts
    # Nothing of a start that would read every table again, in the card or its preview.
    assert "snapshot every" not in texts and "snapshot.mode" not in texts
    assert "left no replication slot" not in texts


def test_a_load_that_ended_unfinished_still_says_so() -> None:
    texts = _texts(_job("FAILED"))
    assert NOT_FINISHED in texts and RUNNING not in texts
    assert "snapshot.mode = initial" in texts


def test_a_running_load_without_a_slot_still_says_that_cdc_reads_again() -> None:
    texts = _texts(_job("RUNNING", slot=None))
    assert "This CDC start will re-read every selected table" in texts and RUNNING not in texts


def test_a_fresh_copy_that_the_operator_chose_is_said_during_the_load() -> None:
    texts = _texts(_job("RUNNING"), mode="manual")
    assert "Manual re-snapshots instead of resuming from this load's slot" in texts
    assert NOT_FINISHED not in texts and RUNNING not in texts
