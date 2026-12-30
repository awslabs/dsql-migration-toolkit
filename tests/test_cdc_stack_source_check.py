# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""A cdc-stack that reads another source database than this session is not started, retried or
attached (ui/data_migration/_cdc_source_check.py), and a deploy always reads the source the
session is connected to.

The stack's source host, port, engine and PostgreSQL database are fixed when its
infrastructure is deployed. Start CDC compared none of them with the session's source, so on a
stack left from another source it streamed that database into the target with no notice. And
the Deploy form saved the first source's host, so a deploy after reconnecting still read it.
Doubles only: no AWS, no source, no Aurora DSQL.
"""

from __future__ import annotations

import asyncio
import threading
from types import SimpleNamespace

import pytest

from dsql_migrator.config import SecretValue
from dsql_migrator.core.models import SourceConnectionConfig, SourceType, TargetConnectionConfig
from dsql_migrator.core.secrets import cdc_source_secret_name
from dsql_migrator.core.table_selection import TableSelection
from dsql_migrator.ui.data_migration import (
    DataMigrationState,
    MigrationType,
    _cdc_infra_prefill,
    _render_cdc_existing_infra_banner,
    _cdc_ui,
    cdc_discovery_fingerprint,
)
from dsql_migrator.ui.data_migration._cdc_source_check import (
    SAME_SOURCE_LABEL,
    DATABASE_NAME_HEADER,
    CdcSource,
    cdc_database_name_refusal,
    cdc_source_difference,
    cdc_stack_source,
    own_cdc_source_block,
    session_cdc_source,
)
from dsql_migrator.ui.session import SessionConnectionState

from _fake_rds import client_error, serve
from tests import test_ui_data_migration as udm

MYSQL, PG = SourceType.MYSQL, SourceType.POSTGRES
STAGING = "staging-a.abc.us-east-1.rds.amazonaws.com"
PROD = "prod-b.abc.us-east-1.rds.amazonaws.com"
OTHER = "This CDC infrastructure reads a different source database"
CHECK = "Check that this CDC infrastructure reads your source database"


def _params(host=STAGING, port="3306", engine="mysql", database="", **extra):
    return {
        "SourceDbHostname": host, "SourceDbPort": port, "EngineType": engine,
        "PgDatabaseName": database, "DeploySink": "false", "MskBootstrapServers": "", **extra,
    }


def _config(host=PROD, port=3306, engine=MYSQL, database="app", username="u"):
    return SourceConnectionConfig(
        source_type=engine, host=host, port=port, database=database, username=username
    )


def _session(config=None):
    session = SessionConnectionState()
    if config is not None:
        session.set_source(config, SecretValue("pw"))
    session.set_target(TargetConnectionConfig(
        cluster_endpoint="x.dsql.us-east-1.on.aws", region="us-east-1"))
    return session


@pytest.mark.parametrize(
    ("stack", "config", "expected"),
    [
        (_params(PROD), _config(), None),
        (_params(PROD.upper() + "."), _config(), None),  # DNS names ignore case
        (_params(), _config(), "host"),
        (_params(PROD, port="3307"), _config(), "source"),
        (_params(PROD, engine="postgres", database="app"), _config(), "source"),
        (_params(PROD, "5432", "postgres", "app"), _config(port=5432, engine=PG), None),
        (_params(PROD, "5432", "postgres", "App"), _config(port=5432, engine=PG), "source"),
        # MySQL captures every database, so the connection's one says nothing.
        (_params(PROD, database="x"), _config(), None),
        # Unknown on either side never blocks.
        ({}, _config(), None),
        (None, _config(), None),
        ({"SourceDbHostname": PROD}, _config(), None),
        (_params(PROD, "5432", "postgres", ""), _config(port=5432, engine=PG), None),
        (_params(), None, None),
    ],
)
def test_the_comparison(stack, config, expected) -> None:
    assert cdc_source_difference(cdc_stack_source(stack), session_cdc_source(config)) == expected


# --- Start CDC and Retry CDC ----------------------------------------------------------------


def _start(monkeypatch, *, host=PROD, port=3306, stack=None, cached=None, confirm=False,
           profile=None):
    """The real Start CDC worker, with a session on ``host`` and a stack described as
    ``stack``. ``cached``: what the last probe read (none: the worker's describe decides)."""
    real = _cdc_ui._start_cdc_deploy

    def _with_host(ui, state, jobs, refresh, *, inventory=None, session=None):
        session.source_config.host = host
        session.source_config.port = port
        session.aws_profile = profile
        return real(ui, state, jobs, refresh, inventory=inventory, session=session)

    monkeypatch.setattr(_cdc_ui, "_start_cdc_deploy", _with_host)
    state = DataMigrationState()
    state.migration_type = MigrationType.CDC_ONLY
    state.set_selection(TableSelection(selected_tables=["app.orders"]))
    state.set_cdc_deployed_source(cdc_stack_source(cached))
    if confirm:
        state.confirm_cdc_source_hosts((state.cdc_stack_name, STAGING.lower(), PROD.lower()))
    udm._g5_patch_source(monkeypatch, live={"app.orders": udm._g5_live(udm._G5_OLD)})
    return udm._g5_run(
        monkeypatch, state=state, source_password=SecretValue("pw"), describe_params=stack,
    )


def test_start_is_refused_by_the_job_when_only_the_fresh_describe_shows_another_host(monkeypatch):
    run = _start(monkeypatch, stack=_params())
    assert run["kwargs"] == {}  # run_cdc_start never ran
    message = str(run["error"])
    assert message.startswith(f"Start CDC blocked: {CHECK}")
    assert STAGING in message and PROD in message
    # The card reads the same source, so it offers the confirmation.
    assert run["state"].cdc_deployed_source.host == STAGING


def test_start_is_refused_on_another_port_even_when_the_host_names_were_confirmed(monkeypatch):
    run = _start(monkeypatch, stack=_params(port="3307"), confirm=True)
    assert run["kwargs"] == {} and str(run["error"]).startswith(f"Start CDC blocked: {OTHER}")


def test_retry_is_refused_before_a_job_when_the_probe_already_read_another_source(monkeypatch):
    # Retry CDC opens no dialog and shows no Start button.
    run = _start(monkeypatch, cached=_params(port="3307"), stack=_params(port="3307"))
    assert not run["submitted"]
    assert [n["header"] for n in run["notices"]] == [OTHER]


@pytest.mark.parametrize("stack", [
    _params(PROD.upper()),
    {k: v for k, v in _params().items() if k != "SourceDbHostname"},
])
def test_start_runs_for_the_same_source_and_for_a_stack_that_does_not_say(monkeypatch, stack):
    run = _start(monkeypatch, stack=stack)
    assert run["error"] is None and run["kwargs"]


def test_start_runs_once_the_operator_confirmed_the_two_host_names(monkeypatch) -> None:
    run = _start(monkeypatch, stack=_params(), cached=_params(), confirm=True)
    assert run["error"] is None and run["kwargs"]


# --- the probe ------------------------------------------------------------------------------


def _changed(monkeypatch) -> list:
    """What Start CDC changes on Aurora DSQL before it starts the connectors."""
    changed: list = []
    monkeypatch.setattr(
        _cdc_ui, "_apply_start_cdc_overlay", lambda *_a, **_k: changed.append("overlay"))
    return changed


@pytest.mark.parametrize("host", [PROD, "localhost"])
def test_start_gives_the_operators_secret_to_a_host_that_may_get_it(monkeypatch, host) -> None:
    account = serve(monkeypatch, instances=[PROD])
    run = _start(monkeypatch, host=host, stack=_params(host, SourceSecretName="team/source"),
                 profile="work")
    assert run["error"] is None and run["kwargs"]
    assert {(profile, region) for profile, region, _config in account.clients} == (
        {("work", "us-east-1")} if host == PROD else set())


@pytest.mark.parametrize("host, error, said", [
    # An earlier version deployed the stack without this check.
    ("prod-b.xyz.us-east-1.rds.amazonaws.com", None, "no DB instance or cluster"),
    ("db.example", None, "'db.example' is neither"),
    (PROD, client_error("AccessDenied"), "needs rds:DescribeDBInstances"),
    (PROD, TimeoutError(), "Try again."),
])
def test_start_does_not_give_the_operators_secret_to_any_other_host(
    monkeypatch, host, error, said
) -> None:
    serve(monkeypatch, instances=[PROD], error=error)
    changed = _changed(monkeypatch)
    run = _start(monkeypatch, host=host, stack=_params(host, SourceSecretName="team/source"))
    assert run["kwargs"] == {} and changed == []  # no connector, and nothing changed
    pointer, text = str(run["error"]).split("\n", 1)
    assert pointer.startswith("Start CDC blocked: The password of the secret cannot go to this")
    assert said in text and "choose Delete CDC infrastructure and deploy it again." in text


def test_start_checks_the_host_again_right_before_the_connectors(monkeypatch) -> None:
    # Another session can deploy the stack's name for another host during the checks.
    account = serve(monkeypatch, instances=[PROD])
    monkeypatch.setattr(
        _cdc_ui, "_apply_start_cdc_overlay", lambda *_a, **_k: account._instances.clear())
    run = _start(monkeypatch, stack=_params(PROD, SourceSecretName="team/source"))
    assert run["kwargs"] == {} and "no DB instance or cluster" in str(run["error"])


def test_the_tools_own_secret_needs_no_check_of_the_host(monkeypatch) -> None:
    # Deploy made it from the login that was typed for this host.
    account = serve(monkeypatch)
    own = cdc_source_secret_name(DataMigrationState().cdc_stack_name)
    run = _start(monkeypatch, host="db.example", stack=_params("db.example", SourceSecretName=own))
    assert run["error"] is None and run["kwargs"] and account.clients == []


# --- A PostgreSQL database name that is not one in a connection URL -------------------------


@pytest.mark.parametrize("name", [
    "app?x=1", "app%41", "a$b", "${user}", "a+b", "a/b", "a\\b",
])
def test_cdc_cannot_read_a_database_with_a_character_of_a_url_in_its_name(name) -> None:
    for source in (session_cdc_source(_config(engine=PG, database=name)),
                   cdc_stack_source(_params(engine="postgres", database=name)),
                   cdc_stack_source(_params(engine="", database=name))):
        refusal = cdc_database_name_refusal(source)
        assert f"'{name}'" in refusal and "Full load only" in refusal
    # MySQL CDC does not connect to one database.
    assert cdc_database_name_refusal(session_cdc_source(_config(database=name))) is None


@pytest.mark.parametrize("name", [
    "app", "My-App_2.old", "a b", "a&b=c:d#e", "\uac00\ub098", "", None,
])
def test_cdc_reads_a_database_with_any_other_name(name) -> None:
    assert cdc_database_name_refusal(session_cdc_source(_config(engine=PG, database=name))) is None
    assert cdc_database_name_refusal(None) is None


def test_start_does_not_connect_to_a_database_with_such_a_name(monkeypatch) -> None:
    changed = _changed(monkeypatch)
    for name, starts in (("app", True), ("app?x=1", False)):
        run = udm._run_start_cdc_capture(
            monkeypatch, source_type=PG, catch=True,
            describe_params=_params(PROD, "5432", "postgres", name))
        assert bool(run["kwargs"]) is starts and changed == ["overlay"]
    pointer, text = str(run["error"]).split("\n", 1)
    assert pointer.startswith(f"Start CDC blocked: {DATABASE_NAME_HEADER}.")
    assert "'app?x=1'" in text and "deploy it again." in text


def _probe(monkeypatch, state, session, stacks):
    import dsql_migrator.core.cdc_deployer as deployer
    from dsql_migrator.ui.data_migration._cdc_status import _probe_cdc_stack_phase

    class _Deployer:
        def describe_stack_or_none(self, name):
            if name not in stacks:
                return None
            return SimpleNamespace(
                stack_status="CREATE_COMPLETE", is_stable=True, current_parameters=stacks[name])

        def list_cdc_stacks(self):
            return [(name, "CREATE_COMPLETE") for name in stacks]

    monkeypatch.setattr(deployer, "build_cdc_stack_deployer", lambda *a, **k: _Deployer())
    _probe_cdc_stack_phase(state, session)


def test_the_probe_reads_the_source_of_its_own_stack_and_of_each_attach_candidate(monkeypatch):
    state, session = DataMigrationState(), _session(_config())
    before = cdc_discovery_fingerprint(state)
    _probe(monkeypatch, state, session, {
        state.cdc_stack_name: _params(PROD), "dsql-cdc-old": _params(), "dsql-cdc-new": {}})
    assert state.cdc_deployed_source == CdcSource(MYSQL, PROD, 3306)
    assert state.cdc_other_stack_sources == {"dsql-cdc-old": CdcSource(MYSQL, STAGING, 3306)}
    after = cdc_discovery_fingerprint(state)
    assert after != before
    # The same stack redeployed for another source must redraw the page.
    _probe(monkeypatch, state, session, {
        state.cdc_stack_name: _params(), "dsql-cdc-old": _params(), "dsql-cdc-new": {}})
    own_changed = cdc_discovery_fingerprint(state)
    assert own_changed != after
    # So must an attach candidate: its Attach is then offered, or withheld.
    _probe(monkeypatch, state, session, {
        state.cdc_stack_name: _params(), "dsql-cdc-old": _params(PROD), "dsql-cdc-new": {}})
    assert cdc_discovery_fingerprint(state) != own_changed
    # A deleted stack leaves nothing to judge.
    _probe(monkeypatch, state, session, {})
    assert state.cdc_deployed_source is None and state.cdc_other_stack_sources == {}


# --- the CDC card ---------------------------------------------------------------------------


class _Ui(udm._RecordingUi):
    """The recording double, with the value a test typed into every input."""

    typed = ""

    def input(self, label="", *_a, **_k):
        element = super().input(label)
        element.value = self.typed
        return element


def _button(ui, text):
    (button,) = [b for b in ui.buttons if b.text == text]
    return button


def _card(state, session, phase="infra", render=None, typed=""):
    state.set_cdc_stack_phase(phase, status="CREATE_COMPLETE")
    ui, refreshed = _Ui(), []
    ui.typed = typed
    (render or _cdc_ui._render_cdc_start_action)(
        ui, state, udm._StubJobManager({}), lambda: refreshed.append(1), session=session)
    return ui, refreshed


def _card_state(stack):
    state = udm._cdc_state_ready_for_deploy()  # the prerequisite checks passed
    state.set_cdc_has_committed_offset(True)  # ...and it has a position to start from
    state.migration_type = MigrationType.CDC_ONLY
    state.set_selection(TableSelection(selected_tables=["app.orders"]))
    state.set_cdc_stack_phase("infra", status="CREATE_COMPLETE")
    state.set_cdc_deployed_source(cdc_stack_source(stack))
    return state


def test_the_card_names_the_source_and_says_nothing_more_when_it_is_the_session_s() -> None:
    ui, _ = _card(_card_state(_params(PROD)), _session(_config()))
    text = " ".join(ui.texts)
    assert f"Source of this pipeline: MySQL {PROD}:3306" in text
    assert OTHER not in text and CHECK not in text
    assert "Ready to resume CDC" in text
    assert "disable" not in _button(ui, "Start CDC").props_seen


def test_the_card_blocks_start_on_another_source_and_offers_another_stack_name() -> None:
    state = _card_state(_params(port="3307"))
    ui, refreshed = _card(state, _session(_config()), typed="orders")
    text = " ".join(ui.texts)
    assert OTHER in ui.texts and "Ready to resume CDC" not in text
    assert f"MySQL {STAGING}:3307" in text and f"MySQL {PROD}:3306" in text
    assert "disable" in _button(ui, "Start CDC").props_seen and OTHER in ui.tooltips
    assert SAME_SOURCE_LABEL not in ui.texts  # nothing to confirm: it is another source
    _button(ui, "Use this name").on_click()
    assert state.cdc_stack_name == "dsql-cdc-orders" and refreshed == [1]
    assert state.cdc_deployed_source is None  # the other stack's; the next probe reads this one


@pytest.mark.parametrize("typed", ["", "a b", "stack"])  # none, invalid, the current name
def test_another_stack_name_must_be_a_new_valid_one(typed) -> None:
    state = _card_state(_params(port="3307"))
    ui, refreshed = _card(state, _session(_config()), typed=typed)
    _button(ui, "Use this name").on_click()
    assert state.cdc_stack_name == DataMigrationState().cdc_stack_name and refreshed == []


def test_a_different_host_name_alone_is_confirmed_on_the_card() -> None:
    state, session = _card_state(_params()), _session(_config())
    ui, refreshed = _card(state, session)
    assert CHECK in ui.texts and "disable" in _button(ui, "Start CDC").props_seen
    (body,) = [t for t in ui.texts if "One database can have several host names" in t]
    assert STAGING in body and PROD in body
    _button(ui, SAME_SOURCE_LABEL).on_click()
    assert refreshed == [1] and own_cdc_source_block(state, session) is None
    ui, _ = _card(state, session)
    assert CHECK not in ui.texts and "disable" not in _button(ui, "Start CDC").props_seen
    # It covers these two names only.
    session.set_source(_config("third-c.example.com"), SecretValue("pw"))
    assert own_cdc_source_block(state, session).confirmable


def test_a_start_clicked_after_another_tab_reconnected_opens_no_dialog(monkeypatch) -> None:
    state, session = _card_state(_params(PROD)), _session(_config())
    ui, refreshed = _card(state, session)
    opened = []

    async def _open(*_a, **_k):
        opened.append(1)

    monkeypatch.setattr(_cdc_ui, "_open_cdc_start_dialog", _open)
    session.set_source(_config(STAGING), SecretValue("pw"))
    asyncio.run(_button(ui, "Start CDC").on_click())
    assert opened == [] and refreshed == [1]


def test_retry_is_disabled_and_a_running_pipeline_says_it_reads_another_source() -> None:
    state = _card_state(_params(port="3307"))
    source, sink = _cdc_ui.cdc_expected_connector_names(state.cdc_stack_name)

    def _partial(ui, state, jobs, refresh, *, session):
        _cdc_ui._render_cdc_partial_actions(
            ui, state, jobs, refresh, names=[source], expected=[source, sink], session=session)

    ui, _ = _card(state, _session(_config()), "partial", _partial)
    assert "disable" in _button(ui, "Retry CDC").props_seen
    ui, _ = _card(state, _session(_config()), "running")
    assert OTHER in ui.texts


def test_the_prerequisites_step_does_not_call_another_source_s_stack_ready() -> None:
    def _text(stack):
        ui, _ = _card(_card_state(stack), _session(_config()), "infra",
                      _cdc_ui._render_cdc_infra_prep_section)
        return ui.texts

    assert "CDC infrastructure is ready" in _text(_params(PROD))
    texts = _text(_params(port="3307"))
    assert OTHER in texts and "CDC infrastructure is ready" not in texts


# --- Attach ---------------------------------------------------------------------------------


def _panel(ui, state, refresh, session):
    _cdc_ui._render_cdc_adopt_or_deploy_choice(
        ui, state, udm._StubJobManager({}), refresh, state.cdc_other_stacks, session=session)


def _banner(ui, state, refresh, session):
    _render_cdc_existing_infra_banner(
        ui, state, refresh, job_manager=udm._StubJobManager({}), session=session)


@pytest.mark.parametrize("render", [_panel, _banner])
def test_attach_is_withheld_for_another_source_and_offered_once_confirmed(render) -> None:
    state, session = DataMigrationState(), _session(_config())
    state.set_cdc_other_stacks([
        ("dsql-cdc-port", "CREATE_COMPLETE"), ("dsql-cdc-host", "CREATE_COMPLETE"),
        ("dsql-cdc-mine", "CREATE_COMPLETE"), ("dsql-cdc-unknown", "CREATE_COMPLETE")])
    state.set_cdc_other_stack_sources({
        "dsql-cdc-port": cdc_stack_source(_params(port="3307")),
        "dsql-cdc-host": cdc_stack_source(_params()),
        "dsql-cdc-mine": cdc_stack_source(_params(PROD))})

    def _attachable(ui):
        return [b.text for b in ui.buttons if b.text.startswith("Attach to ")]

    ui, refreshed = _Ui(), []
    render(ui, state, lambda: refreshed.append(1), session)
    assert _attachable(ui) == ["Attach to dsql-cdc-mine", "Attach to dsql-cdc-unknown"]
    assert "dsql-cdc-port reads a different source database" in ui.texts
    assert "Check which source database dsql-cdc-host reads" in ui.texts
    _button(ui, SAME_SOURCE_LABEL).on_click()  # one button: only the host-name case
    assert refreshed == [1]
    ui = _Ui()
    render(ui, state, lambda: None, session)
    assert "Attach to dsql-cdc-host" in _attachable(ui)
    # The confirmation is the same one Start CDC reads after the attach.
    assert state.adopt_cdc_stack("dsql-cdc-host")
    state.set_cdc_deployed_source(cdc_stack_source(_params()))
    assert own_cdc_source_block(state, session) is None


def test_attach_rechecks_the_source_at_the_click() -> None:
    state, session = DataMigrationState(), _session(_config())
    state.set_cdc_other_stacks([("dsql-cdc-mine", "CREATE_COMPLETE")])
    state.set_cdc_other_stack_sources({"dsql-cdc-mine": cdc_stack_source(_params(PROD))})
    ui, refreshed = _Ui(), []
    _panel(ui, state, lambda: refreshed.append(1), session)
    session.set_source(_config(STAGING), SecretValue("pw"))
    _button(ui, "Attach to dsql-cdc-mine").on_click()
    assert state.cdc_stack_name != "dsql-cdc-mine" and refreshed == [1]


# --- Deploy: always the connected source ----------------------------------------------------


def _bound(config):
    state, session = DataMigrationState(), _session(config)
    state.bind_session(session)
    return state, session


def test_the_deploy_form_never_keeps_an_earlier_source_s_host() -> None:
    state, session = _bound(_config(STAGING))
    _cdc_ui._render_cdc_infra_form(udm._RecordingUi(), state, session=session)
    assert "source_db_hostname" not in state.cdc_infra_inputs()
    session.set_source(_config(PROD), SecretValue("pw"))
    assert _cdc_infra_prefill(state, session, lookup_arn=False)["source_db_hostname"] == PROD
    # A session saved by an earlier version carries one.
    state.set_cdc_infra_inputs({"vpc_id": "vpc-1", "source_db_hostname": STAGING})
    values = _cdc_infra_prefill(state, session, lookup_arn=False)
    assert values == {"vpc_id": "vpc-1", "source_db_hostname": PROD}
    session.source_config = None
    assert _cdc_infra_prefill(state, session, lookup_arn=False) == {"vpc_id": "vpc-1"}


def _derive(monkeypatch, state, session, vpc, subnets):
    import dsql_migrator.core.rds_metadata as rds

    monkeypatch.setattr(rds, "build_rds_client", lambda *a, **k: object())
    monkeypatch.setattr(rds, "fetch_source_network", lambda *a, **k: vpc and rds.SourceInstanceInfo(
        vpc_id=vpc, subnet_ids=subnets, db_subnet_group="g", db_identifier="db"))
    return _cdc_ui.derive_cdc_vpc_from_source(state, session)


def _network(state, session):
    values = _cdc_infra_prefill(state, session, lookup_arn=False)
    return values.get("vpc_id"), values.get("connector_subnet_ids")


def test_a_network_derived_from_an_earlier_source_is_dropped_with_it(monkeypatch) -> None:
    state, session = _bound(_config(STAGING))
    assert _derive(monkeypatch, state, session, "vpc-a", ("subnet-a",))
    # The same source again, in another case: kept.
    session.set_source(_config(STAGING.upper()), SecretValue("pw"))
    assert _network(state, session) == ("vpc-a", "subnet-a")
    session.set_source(_config(PROD), SecretValue("pw"))
    assert _network(state, session) == (None, None)
    assert state.cdc_vpc_provenance is None
    # The next discovery derives it from the new source.
    assert _derive(monkeypatch, state, session, "vpc-b", ("subnet-b",))
    assert _network(state, session) == ("vpc-b", "subnet-b")


def test_the_discovery_derives_the_network_of_a_new_source_by_itself(monkeypatch) -> None:
    # It can run before the deploy form is drawn, which also drops the earlier source's.
    state, session = _bound(_config(STAGING))
    assert _derive(monkeypatch, state, session, "vpc-a", ("subnet-a",))
    session.set_source(_config(PROD), SecretValue("pw"))
    assert _derive(monkeypatch, state, session, "vpc-b", ("subnet-b",))
    assert _network(state, session) == ("vpc-b", "subnet-b")


def test_a_typed_network_is_kept_when_the_source_changes(monkeypatch) -> None:
    state, session = _bound(_config(STAGING))
    _derive(monkeypatch, state, session, "vpc-a", ("subnet-a",))
    fields = state.cdc_infra_inputs()
    state.set_cdc_infra_inputs({**fields, "vpc_id": "vpc-typed"})
    session.set_source(_config(PROD), SecretValue("pw"))
    # The derived subnets are in the first source's VPC, not in the typed one.
    assert _network(state, session) == ("vpc-typed", None)


def _deploy(monkeypatch, connect, *, meanwhile=None):
    """Deploy CDC infrastructure for the source that ``connect`` connects the session to, after
    the form was shown for another one. ``meanwhile``: what another tab does during the AWS
    calls. Returns the stack's parameters, the logins saved for it and what the page said."""
    import nicegui.run as nrun

    import dsql_migrator.core.cdc_deployer as deployer
    import dsql_migrator.core.dsql_metadata as metadata
    import dsql_migrator.core.ec2_metadata as ec2
    import dsql_migrator.core.rds_metadata as rds
    import dsql_migrator.core.secrets as secrets
    from dsql_migrator.core.cdc import MskSeedAdmission

    from tests import test_g131_table_list_warning as g131

    created: dict = {}
    saved: list = []
    said: list = []

    def _egress(*_a, **_k):
        if meanwhile is not None:
            meanwhile(session)
        return True, ""

    monkeypatch.setattr(nrun, "io_bound", asyncio.to_thread)
    monkeypatch.setattr(ec2, "build_ec2_client", lambda *a, **k: object())
    monkeypatch.setattr(ec2, "verify_subnet_egress", _egress)
    monkeypatch.setattr(metadata, "build_dsql_client", lambda *a, **k: None)
    monkeypatch.setattr(
        metadata, "fetch_dsql_cluster_arn",
        lambda *a, **k: "arn:aws:dsql:us-east-1:111122223333:cluster/c")
    monkeypatch.setattr(rds, "parse_rds_region", lambda _host: None)
    for write in ("ensure_source_secret", "update_source_secret"):  # the job's, not the page's
        monkeypatch.setattr(secrets, write, lambda **k: saved.append("before the job"))
    monkeypatch.setattr(deployer, "build_cdc_stack_deployer", lambda *a, **k: object())

    def _job(_handle, *, params, source_login, **_k):
        created.update(params.filled)
        if source_login is not None:
            saved.append((source_login[0], source_login[1].reveal()))

    monkeypatch.setattr(deployer, "run_cdc_infra_deploy", _job)
    monkeypatch.setattr(_cdc_ui, "_msk_seed_admission", lambda *a, **k: MskSeedAdmission())
    monkeypatch.setattr(_cdc_ui, "_estimate_cdc_table_rows", lambda *a: None)
    monkeypatch.setattr(_cdc_ui, "_deploy_one_partition_tables", lambda *a: [])
    monkeypatch.setattr(_cdc_ui, "_log_cdc_event", lambda *a, **k: None)

    class _Jobs(g131._Jobs):
        def submit(self, work):
            work(SimpleNamespace(cancelled=False))
            return "job"

    names = ["shop.a"]
    state = g131._deploy_ready(names)
    session = _session(_config("db.cluster-ro-abc.example.com", username="reader"))
    state.bind_session(session)
    # The form was only looked at while the first source was connected.
    _cdc_ui._render_cdc_infra_form(udm._RecordingUi(), state, session=session)
    state.set_cdc_infra_inputs({
        **state.cdc_infra_inputs(), "vpc_id": "vpc-1",
        "connector_subnet_ids": "subnet-a,subnet-b"})
    connect(session)
    asyncio.run(_cdc_ui._start_cdc_infra_deploy(
        SimpleNamespace(notify=lambda text, **k: said.append(text)), state, _Jobs({}),
        lambda: None, inventory=g131._inventory(names), session=session))
    return created, saved, said


_WRITER = "db.cluster-abc.example.com"
_RDS = "db.cluster-abc.us-east-1.rds.amazonaws.com"
_ARN = "arn:aws:secretsmanager:us-east-1:111122223333:secret:team/source-AbCdEf"


def _as_writer(session) -> None:
    session.set_source(_config(_WRITER, username="writer", port=3310), SecretValue("pw"))


def test_deploy_after_a_reconnect_creates_the_stack_for_the_connected_source(monkeypatch) -> None:
    created, saved, _said = _deploy(monkeypatch, _as_writer)
    assert (created["SourceDbHostname"], created["SourceDbPort"]) == (_WRITER, "3310")
    assert saved == [("writer", "pw")]


@pytest.mark.parametrize("secret_id", [None, _ARN])
def test_a_reconnect_during_a_deploy_never_joins_one_host_and_another_login(
    monkeypatch, secret_id
) -> None:
    # The password of a secret stays in the session with its RDS host, also without the
    # reference. Before, the stack kept the first host and got the second login.
    created, saved, said = _deploy(
        monkeypatch, _as_writer,
        meanwhile=lambda session: session.set_source(
            _config(_RDS), SecretValue("of-the-secret"), secret_id=secret_id),
    )
    assert created == {} and saved == []
    assert "The source connection changed" in said[-1] and "Deploy again" in said[-1]


@pytest.mark.parametrize("host, said_why", [
    (_RDS, None),
    (_WRITER, "is neither"),
    # The same identifier in another account.
    ("db.cluster-xyz.us-east-1.rds.amazonaws.com", "no DB instance or cluster"),
])
def test_a_deploy_with_a_secret_passes_it_with_its_own_rds_host_only(
    monkeypatch, host, said_why
) -> None:
    account = serve(monkeypatch, clusters=[(_RDS, None)])
    created, saved, said = _deploy(
        monkeypatch,
        lambda session: session.set_source(_config(host), SecretValue("pw"), secret_id=_ARN),
    )
    assert saved == []
    assert threading.get_ident() not in account.threads  # not on the event loop
    if host == _RDS:
        assert (created["SourceDbHostname"], created["SourceSecretArn"]) == (_RDS, _ARN)
    else:
        assert created == {} and said_why in said[-1] and "Connect step" in said[-1]


@pytest.mark.parametrize("secret_id", [None, _ARN])
@pytest.mark.parametrize("engine, name, deployed", [
    (PG, "shop", True), (PG, "shop?x=1", False), (MYSQL, "shop?x=1", True),
])
def test_deploy_creates_nothing_for_a_database_that_cdc_cannot_read(
    monkeypatch, engine, name, deployed, secret_id
) -> None:
    account = serve(monkeypatch, clusters=[(_RDS, None)])
    created, saved, said = _deploy(
        monkeypatch,
        lambda session: session.set_source(
            _config(_RDS, 5432, engine, name), SecretValue("pw"), secret_id=secret_id),
    )
    assert bool(created) is deployed
    if deployed:
        assert created.get("PgDatabaseName", "shop") == "shop"
    else:
        assert saved == [] and account.clients == []
        assert f"'{name}'" in said[-1] and "Correct the name on the Connect step" in said[-1]
