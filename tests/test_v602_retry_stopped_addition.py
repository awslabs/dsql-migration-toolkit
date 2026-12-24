# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""v0.1.602: a Stop during a Full load + CDC retry's guard leaves the table it kept from
running alone.

The retry took a table the guard REFUSED out of the tables it drops, but not one a Stop
reached first. Nothing of that table loads, yet its foreign keys were dropped and the view
over it was dropped and re-created, losing its triggers.

Doubles only: no Aurora DSQL, no source, no AWS.
"""

from __future__ import annotations

from types import SimpleNamespace

import pytest

from dsql_migrator.core.models import ForeignKeyDef
from dsql_migrator.ui.data_migration._foreign_keys import foreign_keys_blocking_replace
from dsql_migrator.ui.data_migration._full_load_engine import CDC_GUARD_STOPPED
from dsql_migrator.ui.trigger_notices import trigger_log_detail

from tests.test_v596_full_load_trigger_notice import _trigger
from tests.test_v601_retry_trigger_line import _REFUSED, A, B, C, V_C, _cdc_retry, _view


@pytest.mark.parametrize("verdict", [_REFUSED, CDC_GUARD_STOPPED])
def test_an_addition_that_does_not_load_keeps_its_view_and_its_triggers(monkeypatch, verdict):
    # FAILS WITHOUT THE FIX for the stopped one: app.v_c was read, named, dropped and
    # re-created though app.c was never touched.
    migrator, run = _cdc_retry(monkeypatch, verdict, dependent_view_ddls=_view(V_C, C))
    assert C not in migrator.migrated
    assert migrator._inputs.replace_tables == {A}
    assert migrator._dependent_view_ddls_for_replace() == []
    assert [names for names, _f in run.reads] == [[A]]
    (line,) = run.lines
    assert line["detail"] == trigger_log_detail([], writer="load", cdc_migration=True,
                                                dropped=[_trigger(A)])


def test_an_addition_the_guard_let_through_still_has_its_view_re_created(monkeypatch):
    migrator, run = _cdc_retry(monkeypatch, None, dependent_view_ddls=_view(V_C, C))
    assert migrator.migrated and C in migrator.migrated
    assert migrator._inputs.replace_tables == {A, C}
    assert len(migrator._dependent_view_ddls_for_replace()) == 1
    assert [names for names, _f in run.reads] == [[A, C, V_C]]


def test_a_foreign_key_that_references_a_stopped_addition_is_not_dropped(monkeypatch):
    # FAILS WITHOUT THE FIX: app.b's key to app.c was selected for the pre-drop, and nothing
    # re-creates it before cut over.
    key = ForeignKeyDef(name="fk_c", columns=["c_id"], referenced_table=C,
                        referenced_columns=["id"])
    conversions = {B: SimpleNamespace(
        preserved_foreign_keys=[key],
        foreign_key_ddls=["ALTER TABLE app.b ADD CONSTRAINT fk_c FOREIGN KEY (c_id) "
                          "REFERENCES app.c (id) NOT VALID"],
    )}
    assert foreign_keys_blocking_replace(conversions, frozenset({A, C})) == [(B, "fk_c")]
    migrator, _run = _cdc_retry(monkeypatch, CDC_GUARD_STOPPED)
    assert foreign_keys_blocking_replace(conversions, migrator._inputs.replace_tables) == []
