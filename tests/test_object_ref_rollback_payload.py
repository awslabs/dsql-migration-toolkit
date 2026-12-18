# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""v0.1.592 follow-up: ``ObjectRef.unsupported_kind`` is left out of the payload at ``None``.

v0.1.592 added the field (a PostgreSQL aggregate or window function, which Aurora DSQL cannot
host) and wrote it on every trigger, routine and event, ``"unsupported_kind": null`` included.
``ObjectRef`` is ``extra="forbid"``, so a v0.1.591 build -- the image rolled back after an
upgrade -- could load no saved inventory as is: every session was restored without the field
it did not know. The repo's rule for an optional field of a persisted model is to leave it out
at its default (``exclude_if``, as for ``server_settings``, ``nulls_not_distinct`` and
``deferrable``): now only a session holding such a routine carries it.

Doubles only: no database, no AWS.
"""

from __future__ import annotations

import json

import pytest
from pydantic import BaseModel, ConfigDict, Field, ValidationError

from dsql_migrator.core.models import ObjectRef, ObjectType, SourceInventory


class _ObjectRef591(BaseModel):
    """ObjectRef as v0.1.591 declared it."""

    model_config = ConfigDict(extra="forbid")

    name: str = Field(min_length=1)
    object_type: ObjectType


def _plain_inventory() -> SourceInventory:
    return SourceInventory(
        triggers=[ObjectRef(name="shop.trg_audit", object_type=ObjectType.TRIGGER)],
        routines=[ObjectRef(name="shop.sp_recalc", object_type=ObjectType.PROCEDURE),
                  ObjectRef(name="shop.fn_total", object_type=ObjectType.FUNCTION)],
        events=[ObjectRef(name="shop.ev_purge", object_type=ObjectType.EVENT)],
    )


def test_a_plain_trigger_routine_or_event_is_saved_without_the_field() -> None:
    # FAILS WITHOUT THE FIX: every object carried "unsupported_kind": null.
    payload = json.loads(_plain_inventory().model_dump_json())
    refs = payload["triggers"] + payload["routines"] + payload["events"]
    assert len(refs) == 4
    assert all("unsupported_kind" not in ref for ref in refs)
    # ...so v0.1.591's ObjectRef (extra="forbid") validates each one as saved.
    for ref in refs:
        _ObjectRef591.model_validate(ref)
    # And this version reads it back unchanged.
    assert SourceInventory.model_validate(payload) == _plain_inventory()


def test_only_an_aggregate_or_window_function_carries_it() -> None:
    aggregate = ObjectRef(name="public.median", object_type=ObjectType.FUNCTION,
                          unsupported_kind="aggregate")
    dumped = json.loads(aggregate.model_dump_json())
    assert dumped["unsupported_kind"] == "aggregate"
    assert ObjectRef.model_validate(dumped) == aggregate
    # The one object v0.1.591 cannot load as saved (its session store drops the field).
    with pytest.raises(ValidationError):
        _ObjectRef591.model_validate(dumped)
