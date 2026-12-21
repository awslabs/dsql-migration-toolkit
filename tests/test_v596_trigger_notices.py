# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""v0.1.596 step 2: the NiceGUI-free texts and DDL of the target-trigger warnings.

Aurora DSQL runs triggers, so a trigger on a target table fires on the rows Full Load writes
and on the changes CDC applies, and ``DROP TABLE`` drops it with nothing to re-create it. The
Full Load, Start CDC and Replace confirmations, the two jobs' activity-log lines and the Cut
over check build their texts and statements with ``ui.trigger_notices``:

- one ``ALTER TABLE … DISABLE | ENABLE TRIGGER …;`` text for every screen, quoted only where
  PostgreSQL needs it;
- only an 'O' or 'A' trigger fires ('R' never does on Aurora DSQL, verified live), and only on
  an event the writer's statements fire: the load only inserts (pinned next to the fact that
  its two modes issue no UPDATE), and the CDC text says which of the sink's statements fires
  which trigger;
- a dropped trigger is re-created enabled from its definition, so a disabled or replica-only
  one is marked, and the notice says when to disable it again;
- the batch-limit sentences take their number from ``MAX_BATCH_ROWS``, and the Full Load one
  ("splits the batch into smaller transactions") is pinned next to the fact it states, in
  both modes Full Load loads with;
- the activity-log detail names at most 6 triggers and fits ``_MAX_DETAIL_CHARS``.

Pure functions and the in-memory Aurora DSQL double of test_batched_import: no database, no
AWS.
"""

from __future__ import annotations

import ast
from pathlib import Path

import pytest

from dsql_migrator.core import batched_import
from dsql_migrator.core.activity_log import _MAX_DETAIL_CHARS, _safe_detail
from dsql_migrator.core.batched_import import (
    MAX_BATCH_ROWS,
    BatchedImportOptions,
    OnConflictMode,
    _is_retryable_load_error,
)
from dsql_migrator.core.target_introspector import TargetTrigger
from dsql_migrator.ui import trigger_notices
from dsql_migrator.ui.trigger_notices import (
    DISABLED_RECREATED_SENTENCE,
    alter_trigger_statement,
    definitions_text,
    disable_statements,
    dropped_notice,
    firing_notice,
    firing_triggers,
    replace_triggers_sentence,
    trigger_log_detail,
    trigger_names_text,
)
from tests.test_batched_import import _FakeSerializationFailure, _FakeStore, _importer, _rows, _table

# pg_trigger.tgtype bits (PostgreSQL's catalog/pg_trigger.h): ROW 1, BEFORE 2, INSERT 4,
# DELETE 8, UPDATE 16, TRUNCATE 32.
_ROW, _BEFORE, _INSERT, _DELETE, _UPDATE, _TRUNCATE = 1, 2, 4, 8, 16, 32
_AIU = _ROW | _INSERT | _UPDATE

# The two modes Full Load loads with: a plain INSERT into a table it recreates, and for an
# appended one a SELECT of the batch's keys then a plain INSERT of the missing ones
# (_full_load_engine: replaces(name) -> NONE, else SKIP_EXISTING).
_FULL_LOAD_MODES = (OnConflictMode.NONE, OnConflictMode.SKIP_EXISTING)

_SRC = Path(trigger_notices.__file__).resolve().parents[1]

_ORDERS_DEF = (
    "CREATE TRIGGER orders_audit AFTER INSERT OR UPDATE ON app.orders "
    "FOR EACH ROW EXECUTE FUNCTION app.audit()"
)


def _t(
    name: str = "orders_audit",
    *,
    schema: str = "app",
    table: str = "orders",
    enabled: str = "O",
    tgtype: int = _AIU,
    definition: "str | None" = None,
) -> TargetTrigger:
    return TargetTrigger(
        schema=schema,
        table=table,
        name=name,
        enabled=enabled,
        definition=_ORDERS_DEF if definition is None else definition,
        tgtype=tgtype,
    )


def _many(count: int) -> "list[TargetTrigger]":
    return [
        _t(f"trg_{index:02d}", definition=f"CREATE TRIGGER trg_{index:02d} x") for index in range(count)
    ]


_LIMIT = f"{MAX_BATCH_ROWS:,}"

# The Full Load batch-limit sentence, and the fact it states (next test).
_LOAD_LIMIT_SENTENCE = (
    f"Its own writes count toward each batch's {_LIMIT}-row transaction, so a trigger that "
    "writes a row for each row can push a batch past that limit, and the load then splits "
    "the batch into smaller transactions (slower)."
)


# ---------------------------------------------------------------------------
# The module
# ---------------------------------------------------------------------------


def _forbidden_imports(source: str) -> "list[str]":
    """Each import in ``source`` of NiceGUI or of anything in ``dsql_migrator.ui``: the package
    itself (``from dsql_migrator.ui import data_migration``), a module in it, or a relative
    import (``from . import design``, ``from .data_migration import x``)."""
    found = []
    for node in ast.walk(ast.parse(source)):
        if isinstance(node, ast.Import):
            modules = [alias.name for alias in node.names]
        elif isinstance(node, ast.ImportFrom):
            if node.level > 0:
                found.append(f"{'.' * node.level}{node.module or ''}")
                continue
            modules = [node.module or ""]
        else:
            continue
        for module in modules:
            if (
                module.split(".")[0] == "nicegui"
                or module == "dsql_migrator.ui"
                or module.startswith("dsql_migrator.ui.")
            ):
                found.append(module)
    return found


def test_the_module_imports_no_nicegui() -> None:
    """Schema Conversion and the Data Migration package import it at their top level."""
    source = Path(trigger_notices.__file__).read_text(encoding="utf-8")
    assert _forbidden_imports(source) == []


@pytest.mark.parametrize(
    "line",
    [
        "import nicegui",
        "from nicegui import ui",
        "import dsql_migrator.ui",
        "import dsql_migrator.ui.design",
        "from dsql_migrator.ui import data_migration",
        "from dsql_migrator.ui.design import render_notice",
        "from . import design",
        "from .data_migration import x",
    ],
)
def test_the_import_guard_catches_every_form_of_a_ui_import(line: str) -> None:
    assert _forbidden_imports(line) != []


def test_the_import_guard_lets_core_imports_through() -> None:
    assert _forbidden_imports(
        "from dsql_migrator.core import batched_import\n"
        "from dsql_migrator.core.target_introspector import TargetTrigger\n"
        "import dsql_migrator.uiutil\n"
    ) == []


# ---------------------------------------------------------------------------
# The statements
# ---------------------------------------------------------------------------


def test_a_plain_name_is_written_bare() -> None:
    assert disable_statements([_t()]) == "ALTER TABLE app.orders DISABLE TRIGGER orders_audit;"


def test_a_mixed_case_or_spaced_name_is_quoted() -> None:
    trigger = _t("Audit", schema="App", table="Order Items")
    assert disable_statements([trigger]) == 'ALTER TABLE "App"."Order Items" DISABLE TRIGGER "Audit";'


def test_a_reserved_word_is_quoted() -> None:
    assert disable_statements([_t("user")]) == 'ALTER TABLE app.orders DISABLE TRIGGER "user";'


def test_the_enable_statement_quotes_only_the_part_that_needs_it() -> None:
    trigger = _t("set_upd", table="Orders")
    assert alter_trigger_statement(trigger, "ENABLE") == (
        'ALTER TABLE app."Orders" ENABLE TRIGGER set_upd;'
    )


def test_the_disable_and_the_enable_of_one_trigger_differ_only_in_the_verb() -> None:
    """Full Load / Start CDC show the DISABLE and Cut over the ENABLE: one text, two verbs."""
    trigger = _t("Audit", schema="App", table="Order Items")
    disable = alter_trigger_statement(trigger, "DISABLE")
    enable = alter_trigger_statement(trigger, "ENABLE")
    assert disable.replace(" DISABLE TRIGGER ", " ENABLE TRIGGER ") == enable
    assert disable_statements([trigger]) == disable


def test_an_unknown_verb_is_refused() -> None:
    with pytest.raises(ValueError):
        alter_trigger_statement(_t(), "DROP")


def test_every_statement_is_listed_one_per_line_never_capped() -> None:
    statements = disable_statements(_many(20)).splitlines()
    assert len(statements) == 20
    assert statements[0] == "ALTER TABLE app.orders DISABLE TRIGGER trg_00;"
    assert statements[-1] == "ALTER TABLE app.orders DISABLE TRIGGER trg_19;"


def test_a_definition_ends_in_one_semicolon() -> None:
    triggers = [
        _t("a_trg", definition="CREATE TRIGGER a_trg BEFORE INSERT ON app.t FOR EACH ROW EXECUTE FUNCTION f()"),
        _t("b_trg", definition="CREATE TRIGGER b_trg BEFORE INSERT ON app.t FOR EACH ROW EXECUTE FUNCTION f();"),
        _t("c_trg", definition=""),
    ]
    assert definitions_text(triggers).splitlines() == [
        "CREATE TRIGGER a_trg BEFORE INSERT ON app.t FOR EACH ROW EXECUTE FUNCTION f();",
        "CREATE TRIGGER b_trg BEFORE INSERT ON app.t FOR EACH ROW EXECUTE FUNCTION f();",
    ]


def test_a_trigger_found_under_two_asked_names_is_listed_once() -> None:
    assert disable_statements([_t(), _t()]) == "ALTER TABLE app.orders DISABLE TRIGGER orders_audit;"
    assert trigger_names_text([_t(), _t()]) == "orders_audit on app.orders"


# ---------------------------------------------------------------------------
# Names
# ---------------------------------------------------------------------------


def test_names_are_joined_and_capped_at_six() -> None:
    # By schema, table and name, as the catalog read orders them.
    assert trigger_names_text([_t("a"), _t("b", table="items")]) == "b on app.items and a on app.orders"
    assert trigger_names_text([_t("a")]) == "a on app.orders"
    assert trigger_names_text([]) == ""
    assert trigger_names_text([_t("a"), _t("b"), _t("c")]) == (
        "a on app.orders, b on app.orders and c on app.orders"
    )
    text = trigger_names_text(_many(20))
    assert text.startswith("trg_00 on app.orders, trg_01 on app.orders, ")
    assert text.endswith("trg_05 on app.orders and 14 more")
    assert "trg_06" not in text


def test_a_disabled_or_replica_only_trigger_is_marked() -> None:
    text = trigger_names_text([_t("a", enabled="D"), _t("b", enabled="R"), _t("c", enabled="A")])
    assert text == "a on app.orders (disabled), b on app.orders (replica only) and c on app.orders"


# ---------------------------------------------------------------------------
# What fires
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("writer", ["load", "cdc"])
def test_only_an_enabled_or_always_trigger_fires(writer: str) -> None:
    triggers = [_t("o", enabled="O"), _t("a", enabled="A"), _t("d", enabled="D"), _t("r", enabled="R")]
    assert [trigger.name for trigger in firing_triggers(triggers, writer=writer)] == ["a", "o"]


def test_the_load_fires_no_delete_only_trigger_and_cdc_does() -> None:
    delete_only = _t("on_delete", tgtype=_ROW | _DELETE)
    truncate_only = _t("on_truncate", tgtype=_TRUNCATE)
    assert firing_triggers([delete_only, truncate_only], writer="load") == ()
    assert firing_triggers([delete_only, truncate_only], writer="cdc") == (delete_only,)


@pytest.mark.parametrize("tgtype", [_ROW | _UPDATE, _ROW | _BEFORE | _UPDATE, _UPDATE])
def test_the_load_fires_no_update_only_trigger_and_cdc_does(tgtype: int) -> None:
    """A BEFORE UPDATE updated_at trigger (the one Evaluation advises a MySQL source's ON
    UPDATE column to get) never fires on the load's plain INSERTs: no warning, no log line.
    The sink's upsert (ON CONFLICT DO UPDATE) does fire it."""
    on_update = _t("set_updated_at", tgtype=tgtype)
    assert firing_triggers([on_update], writer="load") == ()
    assert firing_notice([on_update], writer="load", cdc_migration=False) is None
    assert firing_notice([on_update], writer="load", cdc_migration=True) is None
    assert trigger_log_detail([on_update], writer="load", cdc_migration=False) is None
    assert firing_triggers([on_update], writer="cdc") == (on_update,)
    assert firing_notice([on_update], writer="cdc", cdc_migration=True) is not None
    assert trigger_log_detail([on_update], writer="cdc", cdc_migration=True) is not None


@pytest.mark.parametrize("mode", _FULL_LOAD_MODES)
def test_fact_full_load_writes_with_a_plain_insert_never_an_update(mode: OnConflictMode) -> None:
    """The fact behind "the load fires only INSERT triggers": in both of Full Load's modes the
    importer sends a plain INSERT (no ON CONFLICT, so no DO UPDATE) and never an UPDATE, even
    when the target already holds a key the batch carries (an appended table)."""
    store = _FakeStore()
    if mode is OnConflictMode.SKIP_EXISTING:
        store.seed(_rows(1), ["id"])
    importer = _importer(store, ["id", "name"], ["id"], options=BatchedImportOptions(on_conflict=mode))
    result = importer.import_rows(_rows(3), _table())
    assert result.failures == 0
    assert store.executed_inserts
    for insert in store.executed_inserts:
        assert insert.sql_text.lstrip().upper().startswith("INSERT")
        assert "ON CONFLICT" not in insert.sql_text
        assert "UPDATE" not in insert.sql_text.upper()


def test_fact_no_module_but_the_importer_names_the_upsert_mode() -> None:
    """Full Load picks NONE or SKIP_EXISTING per table and nothing in the tool asks the importer
    for DO_UPDATE: if a writer starts to upsert, ``TargetTrigger.fires_on_load`` must count
    the UPDATE triggers again."""
    importer = _SRC / "core" / "batched_import.py"
    naming = sorted(
        str(path.relative_to(_SRC))
        for path in _SRC.rglob("*.py")
        if path != importer
        and ("DO_UPDATE" in (text := path.read_text(encoding="utf-8")) or '"do-update"' in text)
    )
    assert naming == []


def test_an_unknown_writer_is_refused() -> None:
    with pytest.raises(ValueError):
        firing_triggers([_t()], writer="validation")
    with pytest.raises(ValueError):
        firing_notice([_t()], writer="validation", cdc_migration=False)


@pytest.mark.parametrize("writer", ["load", "cdc"])
def test_no_notice_and_no_log_when_only_disabled_or_replica_triggers(writer: str) -> None:
    quiet = [_t("d", enabled="D"), _t("r", enabled="R")]
    assert firing_notice(quiet, writer=writer, cdc_migration=False) is None
    assert trigger_log_detail(quiet, writer=writer, cdc_migration=False) is None
    assert firing_notice([], writer=writer, cdc_migration=True) is None


def test_the_firing_notice_lists_only_the_firing_triggers() -> None:
    _header, body, statements = firing_notice(
        [_t("o"), _t("d", enabled="D")], writer="load", cdc_migration=False
    )
    assert statements == "ALTER TABLE app.orders DISABLE TRIGGER o;"
    assert body.startswith("o on app.orders fires as the load writes each row.")
    assert " d on " not in body


# ---------------------------------------------------------------------------
# The load's warning
# ---------------------------------------------------------------------------


def test_the_load_warning_for_one_trigger() -> None:
    header, body, statements = firing_notice([_t()], writer="load", cdc_migration=False)
    assert header == "1 enabled trigger on a table this load writes"
    assert body == (
        "orders_audit on app.orders fires as the load writes each row. The copied rows "
        "already hold what the source's triggers did, so a trigger that fires on them does it "
        "again, and a row it changes no longer matches the source in Validation's CHECKSUM. "
        f"{_LOAD_LIMIT_SENTENCE} Disable it before you start: run the statement below on "
        "Aurora DSQL, one statement at a time outside an explicit transaction (Aurora DSQL "
        "runs one DDL statement per transaction). Enable it again after the load "
        "(ALTER TABLE … ENABLE TRIGGER …)."
    )
    assert statements == "ALTER TABLE app.orders DISABLE TRIGGER orders_audit;"


def test_the_load_warning_for_several_triggers() -> None:
    header, body, statements = firing_notice(
        [_t("a"), _t("b"), _t("c", table="items")], writer="load", cdc_migration=False
    )
    assert header == "3 enabled triggers on tables this load writes"
    assert body.startswith(
        "c on app.items, a on app.orders and b on app.orders fire as the load writes each row."
    )
    assert "Disable them before you start: run the statements below on Aurora DSQL" in body
    assert body.endswith("Enable them again after the load (ALTER TABLE … ENABLE TRIGGER …).")
    assert len(statements.splitlines()) == 3


def test_full_load_only_enables_after_the_load_and_full_load_plus_cdc_at_cut_over() -> None:
    _h, load_only, _s = firing_notice([_t()], writer="load", cdc_migration=False)
    _h, with_cdc, _s = firing_notice([_t()], writer="load", cdc_migration=True)
    assert load_only.endswith("Enable it again after the load (ALTER TABLE … ENABLE TRIGGER …).")
    assert "cut over" not in load_only
    assert with_cdc.endswith(
        "Enable it again at cut over, after CDC's final drain: CDC's writes fire it too."
    )
    assert "after the load" not in with_cdc


def test_the_load_warning_states_the_batch_limit_and_its_consequence() -> None:
    _h, body, _s = firing_notice([_t()], writer="load", cdc_migration=False)
    assert _LOAD_LIMIT_SENTENCE in body


@pytest.mark.parametrize("mode", _FULL_LOAD_MODES)
def test_fact_a_batch_aurora_dsql_refuses_as_over_its_row_limit_is_split_not_failed(
    mode: OnConflictMode,
) -> None:
    """The fact behind "the load then splits the batch into smaller transactions": Aurora
    DSQL refuses a transaction over its row limit with SQLSTATE 54000 (its quotas page), which
    is not a retryable load error, so the loader binary-splits the batch and each half loads
    -- nothing fails and nothing is quarantined. In both modes Full Load loads with."""
    assert _is_retryable_load_error(_FakeSerializationFailure(sqlstate="54000")) is False
    store = _FakeStore()
    store.insert_failures = ["54000"]  # the 2-row batch's INSERT is refused once
    importer = _importer(
        store, ["id", "name"], ["id"], options=BatchedImportOptions(batch_size=2, on_conflict=mode)
    )
    result = importer.import_rows(_rows(2), _table())
    assert [insert.num_rows for insert in store.executed_inserts] == [1, 1]
    assert sorted(store.rows) == [(0,), (1,)]
    assert result.rows_loaded == 2
    assert result.failures == 0
    assert result.quarantined == 0


# ---------------------------------------------------------------------------
# CDC's warning
# ---------------------------------------------------------------------------


def test_the_cdc_warning_for_one_trigger() -> None:
    header, body, statements = firing_notice([_t()], writer="cdc", cdc_migration=True)
    assert header == "1 enabled trigger on a table CDC writes"
    assert body == (
        "orders_audit on app.orders fires on every change the sink applies (its upsert fires "
        "the INSERT and the UPDATE triggers). The changes CDC streams already hold what the "
        "source's triggers did, so a trigger that fires on them does it again, and its own "
        f"writes count toward each chunk's {_LIMIT}-row transaction. Disable it before you "
        "start CDC: run the statement below on Aurora DSQL, one statement at a time outside "
        "an explicit transaction (Aurora DSQL runs one DDL statement per transaction), and "
        "enable it again at cut over, after the final drain."
    )
    assert statements == "ALTER TABLE app.orders DISABLE TRIGGER orders_audit;"
    # The sink falls back to one change per transaction: no "fails" or "splits" clause.
    assert "past that limit" not in body


def test_the_cdc_warning_for_a_delete_only_trigger_names_the_deletes() -> None:
    header, body, statements = firing_notice(
        [_t("on_delete_audit", tgtype=_ROW | _DELETE)], writer="cdc", cdc_migration=True
    )
    assert header == "1 enabled trigger on a table CDC writes"
    assert body.startswith(
        "on_delete_audit on app.orders fires on every delete the sink applies. The changes CDC "
        "streams already hold what the source's triggers did"
    )
    assert "upsert" not in body
    assert "every change" not in body
    assert statements == "ALTER TABLE app.orders DISABLE TRIGGER on_delete_audit;"


@pytest.mark.parametrize(
    "triggers",
    [
        [_t(tgtype=_AIU | _DELETE)],
        [_t("a"), _t("b", tgtype=_ROW | _DELETE)],
    ],
)
def test_the_cdc_warning_says_a_delete_fires_the_delete_triggers(triggers) -> None:  # noqa: ANN001
    body = firing_notice(triggers, writer="cdc", cdc_migration=True)[1]
    assert (
        " on every change the sink applies (its upsert fires the INSERT and the UPDATE "
        "triggers, and a delete fires the DELETE ones). The changes CDC streams"
    ) in body


def test_the_cdc_warning_for_several_triggers() -> None:
    header, body, _s = firing_notice([_t("a"), _t("b")], writer="cdc", cdc_migration=True)
    assert header == "2 enabled triggers on tables CDC writes"
    assert body.startswith("a on app.orders and b on app.orders fire on every change the sink applies")
    assert "Disable them before you start CDC: run the statements below" in body
    assert body.endswith("and enable them again at cut over, after the final drain.")


@pytest.mark.parametrize("writer", ["load", "cdc"])
def test_the_row_limit_in_the_texts_is_max_batch_rows(writer: str, monkeypatch) -> None:  # noqa: ANN001
    body = firing_notice([_t()], writer=writer, cdc_migration=False)[1]
    assert f"{MAX_BATCH_ROWS:,}-row transaction" in body
    monkeypatch.setattr(batched_import, "MAX_BATCH_ROWS", 2500)
    body = firing_notice([_t()], writer=writer, cdc_migration=False)[1]
    assert "2,500-row transaction" in body
    assert f"{MAX_BATCH_ROWS:,}-row" not in body


# ---------------------------------------------------------------------------
# The dropped notice
# ---------------------------------------------------------------------------


def test_the_dropped_notice_for_one_trigger() -> None:
    header, body, definitions = dropped_notice([_t()], cdc_migration=False)
    assert header == "1 trigger is dropped with its table"
    assert body == (
        "orders_audit on app.orders is dropped when this load recreates its table, and nothing "
        "re-creates it (its function is kept). Copy its definition below and run it on Aurora "
        "DSQL after the load."
    )
    assert definitions == f"{_ORDERS_DEF};"


def test_the_dropped_notice_for_several_triggers_in_a_cdc_migration() -> None:
    header, body, definitions = dropped_notice([_t("a"), _t("b", table="items")], cdc_migration=True)
    assert header == "2 triggers are dropped with their tables"
    assert body == (
        "b on app.items and a on app.orders are dropped when this load recreates their tables, "
        "and nothing re-creates them (their functions are kept). Copy their definitions below "
        "and run them on Aurora DSQL at cut over, after CDC's final drain."
    )
    assert len(definitions.splitlines()) == 2


def test_the_dropped_notice_lists_a_trigger_whatever_its_state() -> None:
    _h, body, definitions = dropped_notice(
        [_t("a", enabled="D"), _t("b", enabled="R")], cdc_migration=False
    )
    assert body.startswith("a on app.orders (disabled) and b on app.orders (replica only) are dropped")
    assert len(definitions.splitlines()) == 2
    assert dropped_notice([], cdc_migration=False) is None


def test_the_recreated_enabled_sentence_only_when_a_disabled_or_replica_trigger_is_listed() -> None:
    assert DISABLED_RECREATED_SENTENCE == (
        "A disabled or replica-only trigger is created enabled from its definition: disable it "
        "again only if it was off for a reason other than this migration."
    )
    for enabled in ("O", "A"):
        body = dropped_notice([_t(enabled=enabled)], cdc_migration=False)[1]
        assert DISABLED_RECREATED_SENTENCE not in body
    for enabled in ("D", "R"):
        body = dropped_notice([_t("x"), _t(enabled=enabled)], cdc_migration=False)[1]
        assert body.endswith(f" {DISABLED_RECREATED_SENTENCE}")


def test_more_than_six_dropped_triggers_are_counted_and_every_definition_is_kept() -> None:
    header, body, definitions = dropped_notice(_many(9), cdc_migration=False)
    assert header == "9 triggers are dropped with their tables"
    assert "trg_05 on app.orders and 3 more are dropped" in body
    assert len(definitions.splitlines()) == 9


# ---------------------------------------------------------------------------
# Schema Conversion's REPLACE sentence
# ---------------------------------------------------------------------------


def test_no_trigger_adds_nothing_to_the_replace_confirmation() -> None:
    assert replace_triggers_sentence({}) == ""
    assert replace_triggers_sentence({"app.orders": ()}) == ""


def test_the_replace_sentence_names_the_triggers_it_drops() -> None:
    sentence = replace_triggers_sentence({"app.orders": (_t(),)})
    assert sentence == (
        " It also drops the triggers on these tables: orders_audit on app.orders. Their "
        "functions are kept, and nothing re-creates the triggers: copy their definitions below "
        "and run them after the data load (for a CDC migration, at cut over, after the final "
        "drain)."
    )


def test_the_replace_sentence_when_the_triggers_could_not_be_read() -> None:
    assert replace_triggers_sentence(None) == (
        " Any trigger on a replaced table is dropped with it (the target's triggers could not "
        "be read)."
    )


def test_the_replace_sentence_marks_and_explains_a_disabled_trigger() -> None:
    # Two names asked for, one table stored: the trigger is named once.
    disabled = _t(enabled="D")
    sentence = replace_triggers_sentence({"app.orders": (disabled,), "app.Orders": (disabled,)})
    assert "these tables: orders_audit on app.orders (disabled). Their functions are kept" in sentence
    assert sentence.count("orders_audit") == 1
    assert sentence.endswith(f" {DISABLED_RECREATED_SENTENCE}")
    assert DISABLED_RECREATED_SENTENCE not in replace_triggers_sentence({"app.orders": (_t(),)})


# ---------------------------------------------------------------------------
# The activity-log detail
# ---------------------------------------------------------------------------


def test_the_load_log_detail() -> None:
    assert trigger_log_detail([_t()], writer="load", cdc_migration=False) == (
        "1 enabled trigger on a table this load writes fires as the load writes each row: "
        "orders_audit on app.orders. Disable it (ALTER TABLE … DISABLE TRIGGER …, one "
        "statement at a time) and enable it again after the load."
    )
    assert trigger_log_detail([_t("a"), _t("b")], writer="load", cdc_migration=True) == (
        "2 enabled triggers on tables this load writes fire as the load writes each row: "
        "a on app.orders and b on app.orders. Disable them (ALTER TABLE … DISABLE TRIGGER …, "
        "one statement at a time) and enable them again at cut over, after CDC's final drain."
    )


def test_the_cdc_log_detail() -> None:
    assert trigger_log_detail([_t()], writer="cdc", cdc_migration=True) == (
        "1 enabled trigger on a table CDC writes fires on every change the sink applies: "
        "orders_audit on app.orders. Disable it (ALTER TABLE … DISABLE TRIGGER …, one "
        "statement at a time) and enable it at cut over, after the final drain."
    )


def test_the_cdc_log_detail_for_delete_only_triggers_names_the_deletes() -> None:
    assert trigger_log_detail(
        [_t("on_delete_audit", tgtype=_ROW | _DELETE)], writer="cdc", cdc_migration=True
    ) == (
        "1 enabled trigger on a table CDC writes fires on every delete the sink applies: "
        "on_delete_audit on app.orders. Disable it (ALTER TABLE … DISABLE TRIGGER …, one "
        "statement at a time) and enable it at cut over, after the final drain."
    )
    mixed = trigger_log_detail(
        [_t("a"), _t("b", tgtype=_ROW | _DELETE)], writer="cdc", cdc_migration=True
    )
    assert mixed.startswith("2 enabled triggers on tables CDC writes fire on every change the sink")


@pytest.mark.parametrize("writer", ["load", "cdc"])
def test_the_log_detail_names_six_and_fits_the_activity_line(writer: str) -> None:
    # The longest names the catalog stores (63 bytes each).
    long_name = "t" * 63
    triggers = [
        _t(f"{index:02d}{'x' * 61}", schema="s" * 63, table=long_name) for index in range(20)
    ]
    detail = trigger_log_detail(triggers, writer=writer, cdc_migration=False)
    assert "and 14 more" in detail
    assert "\n" not in detail
    assert len(detail) <= _MAX_DETAIL_CHARS
    # The activity log keeps it whole: one line, under its cap.
    assert _safe_detail(detail) == detail


# ---------------------------------------------------------------------------
# The load's line also names the triggers on the tables it drops (final review)
# ---------------------------------------------------------------------------


def test_the_load_log_detail_names_the_triggers_its_drops_take() -> None:
    # The page header's Run can repeat the last dialog's Drop & reload with no dialog, so the
    # job's one line is what names the triggers those DROP TABLEs take (by name: no
    # definition), whatever their state, and when to re-create them.
    assert trigger_log_detail(
        [], writer="load", cdc_migration=False, dropped=[_t(enabled="D")]
    ) == (
        "1 trigger on a table this load drops and recreates is dropped with it, and nothing "
        "re-creates it: orders_audit on app.orders (disabled). Re-create it after the load."
    )
    assert trigger_log_detail(
        [_t("fires", table="items")], writer="load", cdc_migration=True,
        dropped=[_t("a"), _t("b", enabled="R")],
    ) == (
        "1 enabled trigger on a table this load writes fires as the load writes each row: "
        "fires on app.items. Disable it (ALTER TABLE … DISABLE TRIGGER …, one statement at a "
        "time) and enable it again at cut over, after CDC's final drain. 2 triggers on tables "
        "this load drops and recreates are dropped with them, and nothing re-creates them: a "
        "on app.orders and b on app.orders (replica only). Re-create them at cut over, after "
        "CDC's final drain."
    )
    # Without a dropped trigger the line is the one it was.
    assert trigger_log_detail([_t()], writer="load", cdc_migration=False, dropped=()) == (
        trigger_log_detail([_t()], writer="load", cdc_migration=False)
    )
    assert trigger_log_detail([_t(enabled="D")], writer="load", cdc_migration=False) is None


def test_only_the_load_drops_tables() -> None:
    with pytest.raises(ValueError):
        trigger_log_detail([], writer="cdc", cdc_migration=True, dropped=[_t()])


def test_a_line_with_both_parts_names_six_in_all_and_fits_the_activity_line() -> None:
    # The longest names the catalog stores (63 bytes each), on both sides of the line.
    long_name = "t" * 63
    triggers = [
        _t(f"{index:02d}{'x' * 61}", schema="s" * 63, table=long_name, enabled=state)
        for index, state in zip(range(20), "ODR" * 7)
    ]
    detail = trigger_log_detail(
        triggers, writer="load", cdc_migration=True, dropped=triggers
    )
    fires, lost = detail.split(" 20 triggers on tables this load drops and recreates ")
    # 7 of the 20 fire ('O'): 3 named, and 3 of the 20 dropped.
    assert fires.startswith("7 enabled triggers") and "and 4 more" in fires
    assert "and 17 more" in lost
    assert "\n" not in detail
    assert len(detail) <= _MAX_DETAIL_CHARS
    assert _safe_detail(detail) == detail
