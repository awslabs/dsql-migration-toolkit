# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""A failed connection test on the Connect step: a notice says what is wrong and what to do.

It stays until the next test or until a field changes, and no toast repeats it. The real page
is built against the NiceGUI double of ``test_ui_connect_ai_status``, and once on the real
NiceGUI for what becomes HTML.
"""

from __future__ import annotations

import asyncio

import pytest

from dsql_migrator.config import SecretValue
from dsql_migrator.core.models import ConnectionResult, SourceConnectionConfig
from dsql_migrator.ui import connect as connect_mod
from dsql_migrator.ui.design import INLINE_HINT_TEXT
from dsql_migrator.ui.session import SessionConnectionState, SessionStore
from tests.test_ui_connect_ai_status import _ai_on, _render

_ENDPOINT = "abc123.dsql.us-east-1.on.aws"
_REFUSED = ConnectionResult(
    success=False,
    detail="Connection failed: driver words — What happened. What to do.",
    header="What happened",
    body="What to do.",
    driver_text="driver words",
)
_OK = ConnectionResult(success=True, detail="Connection successful.")
_SAID_OK = (_OK.detail, f"text-sm {INLINE_HINT_TEXT['success']}")
_OTHER_SOURCE = SourceConnectionConfig(host="other.example", port=3306, username="app")


def _test_again(side: str) -> tuple:
    return (
        f"The {side} connection or the AWS profile was changed during this test. Test it again.",
        f"text-sm {INLINE_HINT_TEXT['warning']}",
    )


class _Connect:
    """The page, and the results its connection tests return one after the other."""

    def __init__(self, *results: ConnectionResult, setup=lambda state: None, **kwargs) -> None:
        self.results = list(results)
        self.during: list = []
        self.while_testing = self.while_reading = lambda: None

        def tester(_config, _login):  # noqa: ANN001, ANN202
            self.during.append([self.badge("source"), self.ui.failure("source"),
                                self.badge("target"), self.ui.failure("target")])
            self.while_testing()
            return self.results.pop(0)

        def connected(state: SessionConnectionState) -> None:
            state.set_source(
                SourceConnectionConfig(host="db.example", port=3306, username="app"),
                SecretValue("s3cret"), password_typed=True,
            )
            state.set_target(
                connect_mod.build_target_config(cluster_endpoint=_ENDPOINT, region="us-east-1")
            )
            setup(state)

        self.ui, self.state = _render(
            connected, source_tester=tester, target_tester=tester,
            instance_info_fetcher=lambda *_a: self.while_reading(),
            cluster_name_fetcher=lambda *_a: self.while_reading() or "orders-prod",
            **kwargs,
        )

    def badge(self, side: str) -> str:
        title = {"source": "Source (RDS / Aurora)", "target": "Target (Aurora DSQL)"}[side]
        at = self.ui._index("label", title)
        return next(el for el in self.ui.els[at + 1:] if el.kind == "badge").text

    def test(self, side: str) -> None:
        asyncio.run(self.ui.find_button(f"Test {side} connection").click())

    def field(self, label: str, kind: str = "input"):  # noqa: ANN201
        return next(el for el in self.ui.els if el.kind == kind and el.text == label)

    def said(self, side: str) -> tuple:
        """The line above the test button, and its classes."""
        button = self.ui._index("button", f"Test {side} connection")
        line = [
            el for el in self.ui.els[:button]
            if el.kind == "label" and el.classes_str.startswith("text-sm")
        ][-1]
        return line.text, line.classes_str

    def labels(self) -> list:
        return [el.text for el in self.ui.els if el.kind == "label"]


@pytest.mark.parametrize("side", ["source", "target"])
def test_a_failed_test_is_explained_in_the_card_and_in_no_toast(side: str) -> None:
    page = _Connect(_REFUSED, _REFUSED, _OK)
    assert page.badge(side) == "Not verified" and page.ui.failure(side) is None

    page.test(side)
    assert page.ui.failure(side) == ("What happened", "What to do.", "driver words")
    assert page.badge(side) == "Failed" and page.ui.toasts == []
    assert _REFUSED.detail not in page.labels()

    page.test(side)  # the next test starts clean
    assert page.during[1][0 if side == "source" else 2] == "Not verified"
    assert page.during[1][1 if side == "source" else 3] is None
    assert page.badge(side) == "Failed"

    page.test(side)
    assert page.ui.failure(side) is None and page.badge(side) == "Verified"
    assert page.ui.toasts == [("Connection successful.", "positive")]


@pytest.mark.parametrize(
    "side, kind, label, value",
    [
        ("source", "input", "Host", "other.example"),
        ("source", "number", "Port", 3307),
        ("source", "switch", "Require TLS", True),
        ("source", "input", "Password", "again"),
        ("target", "input", "Cluster endpoint", "zzz999.dsql.us-west-2.on.aws"),
        ("target", "input", "AWS region", "us-west-2"),
        ("target", "input", "Username", "loader"),
    ],
)
def test_a_changed_field_takes_the_failure_away(side, kind, label, value) -> None:
    page = _Connect(_REFUSED, _REFUSED, setup=_ai_on, open_ai_scope=lambda **_k: None)
    for each in ("source", "target"):
        page.test(each)
    fields = [el for el in page.ui.els if el.kind == kind and el.text == label]
    fields[-1 if side == "target" else 0].set_value(value)
    other = "target" if side == "source" else "source"
    assert page.ui.failure(side) is None and page.badge(side) == "Not verified"
    assert page.ui.failure(other) is not None and page.badge(other) == "Failed"
    # Its "Ask AI" button asks about the failure that is gone.
    rows = [
        el for el in page.ui.els if el.kind == "row"
        and any(child.text == "Ask AI to help fix this" for child in el.children)
    ]
    assert len(rows) == 1


def test_another_aws_profile_takes_the_failure_away() -> None:
    page = _Connect(_REFUSED, profiles=("dev",))
    page.test("target")
    page.ui.profile_select().set_value("dev")
    assert page.ui.failure("target") is None and page.badge("target") == "Not verified"


@pytest.mark.parametrize("secret", [None, "my-db"])
def test_another_aws_profile_keeps_the_failure_of_a_password_login(secret) -> None:
    """Only a source that logs in with a secret uses the AWS profile."""
    def failed(state: SessionConnectionState) -> None:
        state.set_source(
            SourceConnectionConfig(host="db.example", port=3306, username="app"),
            SecretValue("s3cret"), secret_id=secret, password_typed=secret is None,
        )
        state.set_source_verified(False, _REFUSED)

    page = _Connect(profiles=("dev",), setup=failed)
    page.ui.profile_select().set_value("dev")
    assert (page.ui.failure("source") is None) is (secret is not None)
    assert page.badge("source") == ("Failed" if secret is None else "Not verified")


def _verified(secret):  # noqa: ANN001, ANN202
    def setup(state: SessionConnectionState) -> None:
        state.set_source(
            SourceConnectionConfig(host="db.example", port=3306, username="app"),
            SecretValue("s3cret"), secret_id=secret, password_typed=secret is None,
        )
        state.set_source_verified(True)
        state.set_target_verified(True)
    return setup


@pytest.mark.parametrize("secret", [None, "my-db"])
def test_another_aws_profile_needs_a_new_test_of_what_it_connects(secret) -> None:
    """The target always, and a source that logs in with a secret. As for an edited field,
    the steps that are open stay open."""
    page = _Connect(profiles=("dev",), setup=_verified(secret))
    assert page.badge("source") == page.badge("target") == "Verified"
    kept = (page.state.source_config, page.state.target_config)

    page.ui.profile_select().set_value("dev")
    assert page.badge("target") == "Not verified" and not page.state.target_verified
    assert page.badge("source") == ("Verified" if secret is None else "Not verified")
    assert page.state.source_verified is (secret is None)
    assert page.state.workflow_unlocked()
    assert (page.state.source_config, page.state.target_config) == kept


def test_a_target_test_says_nothing_about_a_profile_chosen_while_it_ran() -> None:
    page = _Connect(_OK, _OK, profiles=("dev",))
    page.while_testing = lambda: page.ui.profile_select().set_value("dev")
    page.test("target")
    assert page.badge("target") == "Not verified" and page.ui.toasts == [
        ("Using AWS profile: dev.", "positive")
    ]
    assert page.said("target") == _test_again("target")

    page.test("target")  # the same profile before and after
    assert page.badge("target") == "Verified" and page.said("target") == _SAID_OK
    assert page.state.target_cluster_name == "orders-prod"


@pytest.mark.parametrize("side", ["source", "target"])
def test_a_change_in_another_tab_during_a_test_is_seen_in_this_one(side) -> None:
    """The session says "not verified", so this tab must not go on saying the opposite."""
    page = _Connect(_OK, _OK, _OK, profiles=("dev",))
    for each in ("source", "target"):
        page.test(each)
    go_on = "Source and target connections verified. You can continue."
    assert go_on in page.labels() and page.ui.find_button("Next: Evaluation").enabled

    def another_tab() -> None:
        # The line is not green while the next test still runs.
        assert page.said(side) == (f"Testing {side} connection...", "text-sm")
        if side == "target":
            page.state.set_aws_profile("dev")
            page.state.set_target_verified(False)
        else:
            page.state.set_source(_OTHER_SOURCE, SecretValue("x"))
            page.state.set_source_verified(False)

    page.while_testing = another_tab
    page.test(side)
    assert page.badge(side) == "Not verified" and page.said(side) == _test_again(side)
    assert go_on not in page.labels()
    assert not page.ui.find_button("Next: Evaluation").enabled


@pytest.mark.parametrize("result", [_OK, _REFUSED])
@pytest.mark.parametrize("passed", [True, False])
def test_a_target_test_says_nothing_about_the_endpoint_of_another_tab(result, passed) -> None:
    """That endpoint became tested without a test, and the app acts on a CDC stack by whether
    it writes to the tested cluster."""
    other = connect_mod.build_target_config(
        cluster_endpoint="other.dsql.us-east-1.on.aws", region="us-east-1"
    )

    def another_tab() -> None:
        page.state.set_target(other)
        page.state.set_target_verified(passed)  # its own test has passed, or still runs

    page = _Connect(result)
    page.while_testing = another_tab
    page.test("target")
    assert page.state.target_config is other and page.state.target_verified is passed
    assert page.state.target_cluster_name is None and page.state.target_failure is None
    assert page.said("target") == _test_again("target") and page.ui.toasts == []


def test_the_name_of_the_tested_cluster_is_not_given_to_the_one_of_another_tab() -> None:
    def another_tab() -> None:
        page.state.set_target(
            connect_mod.build_target_config(
                cluster_endpoint="other.dsql.us-east-1.on.aws", region="us-east-1"
            )
        )
        page.state.set_target_verified(True)

    page = _Connect(_OK)
    page.while_reading = another_tab
    page.test("target")
    assert page.state.target_cluster_name is None
    assert page.said("target") == _test_again("target")


@pytest.mark.parametrize("side", ["source", "target"])
@pytest.mark.parametrize("change", ["profile", "profile and back", "field"])
def test_a_change_after_the_connection_passed_is_no_success(side, change) -> None:
    """The page then still reads the name of the cluster, or the class of the instance."""
    told: list = []

    def with_a_secret(state: SessionConnectionState) -> None:  # the source uses the profile too
        state.set_aws_profile("ops")
        state.set_source(
            SourceConnectionConfig(host="localhost", port=3306), SecretValue("x"),
            secret_id="my-db",
        )

    page = _Connect(
        _OK, profiles=("dev", "ops"), setup=with_a_secret,
        secret_resolver=lambda *_a, **_k: ("app", SecretValue("s3cret")),
        ai_post_event=lambda **event: told.append(event["text"]),
    )

    def changed() -> None:
        if change == "field":
            page.field("Host" if side == "source" else "AWS region").set_value("us-west-2")
            return
        page.ui.profile_select().set_value("dev")
        if change == "profile and back":
            page.ui.profile_select().set_value("ops")

    page.while_reading = changed
    page.test(side)
    assert page.badge(side) == "Not verified" and page.said(side) == _test_again(side)
    assert _OK.detail not in [text for text, _type in page.ui.toasts] and told == []
    assert page.state.target_cluster_name is None and page.state.source_instance_class is None


def test_the_failure_is_still_there_when_the_step_is_opened_again() -> None:
    def failed(state: SessionConnectionState) -> None:
        state.set_source_verified(False, _REFUSED)
        state.set_target_verified(False, _REFUSED)

    page = _Connect(setup=failed)
    for side in ("source", "target"):
        assert page.badge(side) == "Failed"
        assert page.ui.failure(side) == ("What happened", "What to do.", "driver words")


def test_a_failure_belongs_to_the_last_test_only() -> None:
    state = SessionConnectionState()
    state.set_source_verified(False, _REFUSED)
    state.set_source_verified(False)
    assert state.source_failure is None
    state.set_target_verified(False, _REFUSED)
    state.clear()
    assert state.target_failure is None


@pytest.mark.parametrize(
    "host",
    ["mysql://app:hunter2@db.example:3306/shop", "app:hunter2@db.example",
     "host=db.example password=hunter2"],
)
def test_a_connection_url_entered_as_the_host_goes_nowhere(monkeypatch, host: str) -> None:
    """It can hold the password, and the host is logged and saved with the session."""
    logged: list = []
    monkeypatch.setattr(connect_mod, "log_activity", lambda *a, **k: logged.append((a, k)))
    page = _Connect()
    page.field("Host").set_value(host)
    page.test("source")
    failure = page.ui.failure("source")
    assert failure.header == "Check the source fields"
    assert "not a connection URL" in failure.body and failure.details is None
    assert page.during == [] and logged == []
    assert page.state.source_config.host == "db.example"

    page.field("Cluster endpoint").set_value(host)
    page.test("target")
    failure = page.ui.failure("target")
    assert failure.header == "Check the target fields" and "without https://" in failure.body
    assert page.during == [] and page.state.target_config.cluster_endpoint == _ENDPOINT
    assert "hunter2" not in " ".join(page.labels())


@pytest.mark.parametrize(
    "label, value",
    [
        ("AWS region", "postgresql://app:hunter2@db.example/shop"),
        ("AWS region", "app:hunter2@db.example"),
        ("Username", "postgresql://app:hunter2@db.example/shop"),
    ],
)
def test_a_connection_url_in_another_target_field_goes_nowhere(monkeypatch, label, value) -> None:
    logged: list = []
    monkeypatch.setattr(connect_mod, "log_activity", lambda *a, **k: logged.append((a, k)))
    page = _Connect()
    before = page.state.target_config
    [el for el in page.ui.els if el.kind == "input" and el.text == label][-1].set_value(value)
    page.test("target")
    failure = page.ui.failure("target")
    assert failure.header == "Check the target fields" and "Username" in failure.body
    assert page.during == [] and logged == [] and page.state.target_config == before
    assert "hunter2" not in " ".join([failure.body, *page.labels()])


def test_a_connection_url_entered_as_the_host_is_not_shown_by_the_secret_check() -> None:
    page = _Connect()
    page.field("Host").set_value("mysql://app:hunter2@db.example")
    next(el for el in page.ui.els if el.kind == "radio").set_value(
        connect_mod.AUTH_METHOD_SECRET
    )
    page.test("source")
    failure = page.ui.failure("source")
    assert failure.header == "The source secret could not be used"
    assert "@db.example" in failure.body and "hunter2" not in failure.body


@pytest.mark.parametrize("where", ["database", "username"])
def test_a_connection_url_is_not_a_database_or_a_user_name(where: str) -> None:
    with pytest.raises(ValueError, match="not a host name"):
        connect_mod.build_source_config(
            host="db.example", port=3306, **{where: "mysql://app:hunter2@db.example"}
        )


def test_html_in_a_server_message_is_shown_as_text() -> None:
    """The real page: what a server writes never becomes an element of it."""
    from nicegui import Client, ui

    evil = "<img src=x onerror=alert(1)> <form action=//x>"
    store = SessionStore()
    state = store.get_or_create("s")
    state.set_source_verified(
        False,
        ConnectionResult(success=False, header="Failed", body=evil, driver_text=f"{evil}\n```\n{evil}"),
    )
    client = Client(ui.page("/test-connect-failure"), request=None)
    try:
        with client:
            connect_mod.build_connect_page(store, "s", profile_lister=lambda: [])
        elements = list(client.elements.values())
    finally:
        client.delete()
    assert any(isinstance(el, ui.label) and el.text == evil for el in elements)
    drawn = [str(el.props["innerHTML"]) for el in elements if "innerHTML" in el.props]
    assert any("&lt;img" in html for html in drawn)
    assert not any("<img" in html or "<form" in html for html in drawn)
    (details,) = [
        el for el in elements
        if isinstance(el, ui.expansion) and el.props.get("label") == "Details"
    ]
    assert details.value is False and details.parent_slot.parent.visible
