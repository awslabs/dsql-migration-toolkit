# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""``dsql-migration-toolkit open``, against the in-memory AWS of ``test_app_deploy`` and a desk
whose clock moves only while ``open`` waits, so that ten minutes of waiting take no time."""

from __future__ import annotations

import http.server
import json
import os
import signal
import socket
import stat
import subprocess
import sys
import threading
from collections.abc import Callable, Iterator
from pathlib import Path
from types import SimpleNamespace
from typing import Any, Optional

import pytest
from botocore.exceptions import LoginRefreshRequired, RefreshWithMFAUnsupportedError

from dsql_migrator.core import app_open
from dsql_migrator.core.app_deploy import CredentialsError, DeployError, UsageError
from dsql_migrator.core.app_open import Machine, open_app
from tests.test_app_deploy import (
    HOST,
    NAME,
    NOW,
    REGION,
    TASK,
    FakeAws,
    Person,
    _deployed,
    _error,
    _host,
    _opened_by_session_manager,
    _running,
)

TOKEN = "the-session-token"  # what FakeAws answers
TARGET = f"ecs:{NAME}-cluster_{TASK}_{TASK}-1"
NEXT = "f" * 32  # the task after it
URL = "http://localhost:8080"


class Plugin:
    """The started session-manager-plugin. It runs until it is interrupted, or told to by
    ``ends`` (a time); a ``stubborn`` one ends only when it is killed."""

    def __init__(self, desk: "Desk", command: list[str], options: dict) -> None:
        self.desk, self.command, self.options = desk, command, options
        self.returncode: Optional[int] = None
        self.ends = desk.time + desk.life if desk.life else None
        self.told: list[Any] = []
        options["stdout"].write(desk.says.encode())

    def poll(self) -> Optional[int]:
        if self.returncode is None and self.ends is not None and self.desk.time >= self.ends:
            self.returncode = 0
        return self.returncode

    def wait(self, timeout: float) -> int:
        until = self.desk.time + timeout
        while self.poll() is None and self.desk.time < until:
            self.desk.pass_(1.0)
        if self.returncode is None:
            raise subprocess.TimeoutExpired("plugin", timeout)
        return self.returncode

    def _end(self, how: Any, works: bool) -> None:
        self.told.append(how)
        if works:
            self.returncode = 0

    def send_signal(self, number: int) -> None:
        self._end(number, not self.desk.stubborn)

    def terminate(self) -> None:
        self._end("terminate", not self.desk.stubborn)

    def kill(self) -> None:
        self._end("kill", True)


class Desk:
    """The operator's machine. ``events`` happen when the clock reaches them: a function, or
    an exception, which is raised where ``open`` waits then, as Ctrl-C is."""

    def __init__(self, *events: tuple[float, Any]) -> None:
        self.time = 0.0
        self.events = sorted(events, key=lambda event: event[0])
        self.plugins: list[Plugin] = []
        self.browsed: list[str] = []
        self.taken: dict[int, str] = {}
        self.version = "1.2.896.0\n"
        self.path: Optional[str] = "/bin/session-manager-plugin"
        self.app_answers = True
        self.life = 0.0  # of each plugin started from now on; 0: until it is ended
        self.stubborn = False
        self.says = f"Starting session with SessionId: person-1\n\nPort 8080 opened {TOKEN}\n"

    @classmethod
    def _with_taken(cls, taken: dict[int, str]) -> "Desk":
        desk = cls()
        desk.taken = taken
        return desk

    def pass_(self, seconds: float) -> None:
        until = self.time + seconds
        while self.events and self.events[0][0] <= until:
            self.time, event = self.events.pop(0)
            if isinstance(event, BaseException):
                raise event
            event()
        self.time = until

    def _start(self, command: list[str], **options: Any) -> Plugin:
        assert all(p.poll() is not None for p in self.plugins), "two plugins at once"
        self.plugins.append(Plugin(self, command, options))
        return self.plugins[-1]

    def _answers(self, port: int) -> bool:
        assert str(port) == json.loads(self.plugins[-1].command[5])["Parameters"][
            "localPortNumber"][0]
        if not self.app_answers:
            self.pass_(10.0)  # nothing comes until the probe gives up
        return self.app_answers

    @property
    def machine(self) -> Machine:
        return Machine(
            which=lambda name: self.path, run=lambda *_, **__: SimpleNamespace(stdout=self.version),
            start=self._start, browse=self.browsed.append,
            port_problem=lambda port: self.taken.get(port, ""), answers=self._answers,
            sleep=self.pass_, clock=lambda: self.time)


CTRL_C = KeyboardInterrupt()


@pytest.fixture(autouse=True)
def _no_region_from_this_shell(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("AWS_REGION", raising=False)
    monkeypatch.delenv("AWS_DEFAULT_REGION", raising=False)


@pytest.fixture
def aws() -> FakeAws:
    aws = FakeAws()
    _opened_by_session_manager(aws)
    return aws


def _open(aws: FakeAws, desk: Desk, ask: Optional[Person] = None, **options: Any) -> str:
    ask = ask or Person(interactive=False)
    try:
        open_app(session=aws, ask=ask, machine=desk.machine, now=lambda: NOW, **options)
    finally:
        assert all(p.poll() is not None for p in desk.plugins), "a plugin was left running"
        assert all(p.options["stdout"].closed for p in desk.plugins)
        assert TOKEN not in ask.text
    return ask.text


def _targets(aws: FakeAws) -> list[str]:
    return [kw["Target"] for _, operation, kw in aws.calls if operation == "start_session"]


def _sets(what: Any, **attributes: Any) -> Callable[[], None]:
    return lambda: vars(what).update(attributes)


# --- Through Session Manager -----------------------------------------------------------------


def test_the_app_opens_on_localhost_until_ctrl_c(aws: FakeAws) -> None:
    desk = Desk((3600, CTRL_C))
    text = _open(aws, desk, stack_name=NAME, profile="work")
    (plugin,) = desk.plugins
    request = {"Target": TARGET, "DocumentName": "AWS-StartPortForwardingSession",
               "Parameters": {"portNumber": ["8080"], "localPortNumber": ["8080"]}}
    assert aws.last("start_session") == request
    # The form in which the AWS CLI starts it. The token is not in the process list.
    *command, sent, endpoint = plugin.command
    assert command == ["/bin/session-manager-plugin", "AWS_SSM_START_SESSION_RESPONSE", REGION,
                       "StartSession", "work"]
    assert json.loads(sent) == request and endpoint == f"https://ssm.{REGION}.example.test"
    assert json.loads(plugin.options["env"]["AWS_SSM_START_SESSION_RESPONSE"]) == {
        "SessionId": "person-1", "TokenValue": TOKEN,
        "StreamUrl": f"wss://ssmmessages.{REGION}.example.test/person-1"}
    assert "AWS_SSM_START_SESSION_RESPONSE" not in os.environ
    assert plugin.options["stdin"] == subprocess.DEVNULL
    # An interrupt, not a kill: the plugin then ends its session in AWS too.
    assert plugin.told == [signal.SIGINT]
    assert f"The app is open at {URL}\n" in text and desk.browsed == [URL]
    assert text.endswith("The connection is closed. The app goes on running in AWS.")
    assert len(text.splitlines()) == 5


def test_no_browser_only_says_where_the_app_is(aws: FakeAws) -> None:
    desk = Desk((60, CTRL_C))
    assert f"The app is open at {URL}" in _open(aws, desk, browser=False)
    assert desk.browsed == []


@pytest.mark.parametrize(("version", "old"), [
    ("1.2.497.0", True), ("1.2.99.0", True), ("1.2.498.0", False), ("1.3.0", False),
    ("what?", True), ("", True),
])
def test_an_old_plugin_takes_the_session_as_an_argument(
    aws: FakeAws, version: str, old: bool
) -> None:
    desk = Desk((60, CTRL_C))
    desk.version = version
    text = _open(aws, desk)
    (plugin,) = desk.plugins
    assert (TOKEN in plugin.command[1]) is old
    assert ("AWS_SSM_START_SESSION_RESPONSE" in plugin.options["env"]) is not old
    assert ("is old" in text and "Update it." in text) is old


def test_the_documented_permissions_are_enough(aws: FakeAws) -> None:
    # Those of the policy in the deployment guide for someone who only opens the app. Anything
    # else that open asks AWS for has to be something it can do without.
    allowed = {("cloudformation", "describe_stacks"), ("ecs", "describe_tasks"),
               ("cloudformation", "describe_stack_resources"), ("ecs", "list_tasks"),
               ("ssm", "start_session")}

    class Denied(dict):
        def get(self, call: tuple[str, str], default: Any = None) -> Any:
            return default if call in allowed else _error("AccessDeniedException")

    aws.errors = Denied()
    later = _running(NEXT)
    desk = Desk(
        (100, _sets(aws, running=[])), (100, lambda: _sets(desk, app_answers=False)()),
        (150, _sets(aws, running=[later])), (150, lambda: _sets(desk, app_answers=True)()),
        (300, CTRL_C))
    text = _open(aws, desk, stack_name=NAME)
    assert _targets(aws) == [TARGET, TARGET.replace(TASK, NEXT)] and "again" in text
    assert "describe_stacks" in aws.names() and "list_stacks" not in aws.names()
    assert all(kw.get("StackName") == NAME for _, op, kw in aws.calls if op == "describe_stacks")


def test_a_replaced_task_is_connected_to_again(aws: FakeAws) -> None:
    # Measured on AWS: the plugin stays and its port still accepts, but nothing answers.
    desk = Desk(
        (100, _sets(aws, running=[], tasks=(0, 1))),
        (100, lambda: _sets(desk, app_answers=False)()),
        (150, _sets(aws, running=[_running(NEXT, lastStatus="PENDING")])),
        (170, _sets(aws, running=[_running(NEXT, managedAgents=[])])),
        (190, _sets(aws, running=[_running(NEXT, healthStatus="UNKNOWN")])),
        (210, _sets(aws, running=[_running(NEXT)])),
        (210, lambda: _sets(desk, app_answers=True)()),
        (400, CTRL_C))
    text = _open(aws, desk)
    assert _targets(aws) == [TARGET, TARGET.replace(TASK, NEXT)]
    assert [p.told for p in desk.plugins] == [[signal.SIGINT], [signal.SIGINT]]
    assert desk.browsed == [URL], "no second tab"
    after = text.split("Ctrl-C closes the connection; the app goes on running in AWS.\n")[1]
    assert after.splitlines() == [
        "App: NOT running (0 of 1 task).", after.splitlines()[1],  # and where its log is
        "No task of the app runs. Waiting, for up to 10 minutes.",
        "The app's task is starting. Waiting, for up to 10 minutes.",
        "Session Manager's agent in the app's task is not running yet. Waiting, for up to 10 "
        "minutes.",
        "The app in its task does not answer yet. Waiting, for up to 10 minutes.",
        f"The connection was lost, and is there again: {URL}",
        "", "The connection is closed. The app goes on running in AWS."]


def test_a_port_that_another_program_took_meanwhile_is_not_the_app(aws: FakeAws) -> None:
    # Nothing holds the port while `open` waits for a task. An answer of another program on it
    # read as the app's: "is there again", with the address of a page that is not the app.
    desk = Desk(
        (100, _sets(aws, running=[], tasks=(0, 1))),
        (100, lambda: _sets(desk, app_answers=False)()),
        (150, lambda: desk.taken.update({8080: "is in use"})),
        (200, _sets(aws, running=[_running(NEXT)])),
        (200, lambda: _sets(desk, app_answers=True)()),
        (300, lambda: desk.taken.clear()), (400, CTRL_C))
    text = _open(aws, desk)
    assert _targets(aws) == [TARGET, TARGET.replace(TASK, NEXT)], "no session while it is taken"
    assert text.count("Port 8080 of this machine is in use. Waiting, for up to 10 minutes.") == 1
    assert text.count(f"The connection was lost, and is there again: {URL}") == 1
    # Before the app was ever open there is nothing to hold on to.
    aws.running = []
    desk = Desk((50, lambda: desk.taken.update({8080: "is in use"})),
                (60, _sets(aws, running=[_running()])), (400, CTRL_C))
    with pytest.raises(DeployError, match="^Port 8080 of this machine is in use.$"):
        _open(aws, desk)


def test_an_ended_session_is_started_again_with_one_line(aws: FakeAws) -> None:
    desk = Desk((400, CTRL_C))
    desk.life = 100.0  # the plugin itself ends, as when a session was idle for too long
    text = _open(aws, desk)
    assert len(desk.plugins) == 4 and desk.browsed == [URL]
    assert text.count(f"The connection was lost, and is there again: {URL}") == 3
    assert "Waiting" not in text


@pytest.mark.parametrize(("seconds", "sessions"), [(40, 1), (120, 2)])
def test_a_slow_app_is_not_a_lost_connection(
    aws: FakeAws, seconds: float, sessions: int
) -> None:
    desk = Desk(
        (100, lambda: _sets(desk, app_answers=False)()),
        (100 + seconds, lambda: _sets(desk, app_answers=True)()), (900, CTRL_C))
    _open(aws, desk)
    assert _targets(aws) == [TARGET] * sessions


def test_an_app_that_never_answers_ends_it_with_what_the_plugin_said(aws: FakeAws) -> None:
    desk = Desk()
    desk.app_answers = False
    desk.says += "Connection to destination port failed, check SSM Agent logs.\n"
    ask = Person(interactive=False)
    with pytest.raises(DeployError, match="does not answer through Session Manager") as caught:
        _open(aws, desk, ask)
    assert "destination port failed" in str(caught.value) and TOKEN not in str(caught.value)
    assert "App: running (1 of 1 task)" in str(caught.value)
    assert len(desk.plugins) == 3 and desk.browsed == []
    assert ask.text.count("Connected, and waiting for the app to answer.") == 3


def test_nothing_to_connect_to_is_waited_for_ten_minutes(aws: FakeAws) -> None:
    aws.running, aws.tasks = [], (0, 1)
    desk, ask = Desk(), Person(interactive=False)
    with pytest.raises(DeployError, match="Stopped after 10 minutes. No task of the app runs."):
        _open(aws, desk, ask)
    assert 600 <= desk.time < 620 and not desk.plugins
    assert ask.text.count("No task of the app runs.") == 1
    assert "App: NOT running (0 of 1 task)." in ask.text  # what status says
    ask = Person(interactive=False)
    text = _open(aws, Desk((30, CTRL_C)), ask)
    assert text.endswith("Stopped. Nothing in AWS was changed.")


def test_an_agent_without_a_connection_is_waited_for(aws: FakeAws) -> None:
    aws.errors["ssm", "start_session"] = [_error("TargetNotConnected")] * 3
    text = _open(aws, Desk((60, CTRL_C)))
    assert text.count("Session Manager has no connection to the app yet.") == 1
    assert "a VPC endpoint for ssmmessages." in text and f"open at {URL}" in text


@pytest.mark.parametrize(("service", "operation", "action"), [
    ("ssm", "start_session", "ssm:StartSession"), ("ecs", "describe_tasks", "ecs:DescribeTasks"),
    ("ecs", "list_tasks", "ecs:ListTasks"),
    ("cloudformation", "describe_stack_resources", "cloudformation:DescribeStackResources"),
])
def test_a_denied_call_names_what_to_allow(
    aws: FakeAws, service: str, operation: str, action: str
) -> None:
    aws.errors[service, operation] = _error("AccessDeniedException")
    desk = Desk()
    with pytest.raises(DeployError, match=f"Allow {action}"):
        _open(aws, desk)
    assert not desk.plugins and desk.time == 0


@pytest.mark.parametrize("error", [ConnectionError("no network"), _error("InternalServerError")])
def test_only_an_app_that_was_open_outlives_a_failed_call(aws: FakeAws, error: Any) -> None:
    aws.errors["ssm", "start_session"] = error
    with pytest.raises(DeployError, match="Could not open a session to the app"):
        _open(aws, Desk())
    # The laptop slept: its network comes back after the session is gone.
    aws.errors.clear()
    desk = Desk(
        (100, lambda: aws.errors.update({("ssm", "start_session"): error})),
        (130, aws.errors.clear), (150, lambda: _sets(desk, life=0.0)()), (300, CTRL_C))
    desk.life = 110.0
    text = _open(aws, desk)
    assert text.count("Could not open a session to the app") == 1
    assert f"is there again: {URL}" in text


@pytest.mark.parametrize("error", [
    _error("ExpiredToken"), RefreshWithMFAUnsupportedError(), LoginRefreshRequired(),
])
def test_credentials_that_ran_out_are_not_waited_for(aws: FakeAws, error: Any) -> None:
    desk = Desk((50, lambda: aws.errors.update({("ssm", "start_session"): error})))
    desk.life = 60.0
    with pytest.raises(CredentialsError, match="Sign in again"):
        _open(aws, desk)
    assert desk.time < 120


def test_a_taken_port(aws: FakeAws) -> None:
    desk = Desk((60, CTRL_C))
    desk.taken = {8080: "is in use", 8081: "is in use"}
    text = _open(aws, desk)
    assert "Port 8080 of this machine is in use, so the app opens on 8082." in text
    assert desk.browsed == ["http://localhost:8082"]
    assert aws.last("start_session")["Parameters"] == {
        "portNumber": ["8080"], "localPortNumber": ["8082"]}
    for port, text in ((8081, "--port 8081: that port of this machine is in use"),
                       (0, "not a port"), (65536, "not a port")):
        with pytest.raises(UsageError, match=text):
            _open(aws, Desk._with_taken(desk.taken), port=port)
    desk = Desk((60, CTRL_C))
    _open(aws, desk, port=9000)
    assert desk.browsed == ["http://localhost:9000"]
    with pytest.raises(UsageError, match="8080 to 8180 .* are in use"):
        _open(aws, Desk._with_taken({port: "is in use" for port in range(8080, 8181)}))


def test_the_apps_own_port_is_the_stacks(aws: FakeAws) -> None:
    _opened_by_session_manager(aws, AppPort="9090")
    _open(aws, Desk((60, CTRL_C)))
    assert aws.last("start_session")["Parameters"]["portNumber"] == ["9090"]


def test_without_the_plugin_it_says_how_to_install_it(aws: FakeAws) -> None:
    desk = Desk()
    desk.path = None
    with pytest.raises(DeployError, match="needs the program session-manager-plugin.*nstall it"):
        _open(aws, desk)
    assert "start_session" not in aws.names()


def test_a_plugin_that_does_not_start_is_said(aws: FakeAws) -> None:
    def broken(*_: Any, **__: Any) -> None:
        raise PermissionError(13, "Permission denied")

    desk = Desk()
    desk._start = broken  # type: ignore[method-assign, assignment]
    with pytest.raises(DeployError, match="could not be started: Permission denied"):
        _open(aws, desk)


@pytest.mark.parametrize("again", [False, True])
def test_a_plugin_that_does_not_end_is_killed(aws: FakeAws, again: bool) -> None:
    desk = Desk((60, CTRL_C), *([(62, KeyboardInterrupt())] if again else []))
    desk.stubborn = True
    _open(aws, desk)  # a second Ctrl-C does not leave it behind either
    assert desk.plugins[0].told == [signal.SIGINT, "terminate", "kill"]


# --- The single EC2 host ---------------------------------------------------------------------


def test_an_ec2_host_opens_the_same_way(aws: FakeAws) -> None:
    _host(aws)
    _open(aws, Desk((60, CTRL_C)), stack_name=HOST)
    assert _targets(aws) == ["i-1"]
    aws.power = "pending"
    text = _open(aws, Desk((60, _sets(aws, power="running")), (120, CTRL_C)), stack_name=HOST)
    assert "The host is starting. Waiting" in text and f"open at {URL}" in text
    aws.power = "stopped"
    with pytest.raises(DeployError, match="i-1 is stopped. To start it: aws ec2 start-instances"):
        _open(aws, Desk(), stack_name=HOST)
    aws.power = "running"
    aws.errors["ssm", "start_session"] = _error("TargetNotConnected")
    with pytest.raises(DeployError, match="a VPC endpoint for ssm and ssmmessages"):
        _open(aws, Desk(), stack_name=HOST)


# --- A load balancer, and no app -------------------------------------------------------------


def test_a_load_balancer_has_an_address() -> None:
    aws, desk = FakeAws(), Desk()
    desk.path = None  # no plugin is needed
    _deployed(aws)
    text = _open(aws, desk)
    assert desk.browsed == [f"https://{NAME}-alb.example.test"]
    assert f"App URL: {desk.browsed[0]}" in text and "It is internal" in text
    _deployed(aws, AppDomainName="app.example.com")
    _open(aws, desk, browser=False)
    assert len(desk.browsed) == 1
    _open(aws, desk)
    assert desk.browsed[1:] == ["https://app.example.com"]
    assert aws.names("ssm", "ecs") == []


def test_a_stack_without_an_app_says_what_to_do() -> None:
    aws = FakeAws()
    with pytest.raises(DeployError, match="No stack"):
        _open(aws, Desk())
    aws.add_stack(NAME, "REVIEW_IN_PROGRESS", {})
    with pytest.raises(DeployError, match=f"never applied, and no app. .* --stack-name {NAME}"):
        _open(aws, Desk())
    _deployed(aws, status="CREATE_IN_PROGRESS")["Outputs"] = []
    with pytest.raises(DeployError, match="CREATE_IN_PROGRESS, and has no app to open. Wait for"):
        _open(aws, Desk())
    stack = _opened_by_session_manager(aws, status="ROLLBACK_COMPLETE")
    stack["_resources"] = [{"ResourceType": "AWS::ECS::Service"}]
    with pytest.raises(DeployError, match="ROLLBACK_COMPLETE, and has no app to open. .*destroy"):
        _open(aws, Desk())


def test_the_only_app_stack_is_opened_without_a_name() -> None:
    aws = FakeAws()
    _opened_by_session_manager(aws, name="mine")
    aws.stacks["mine"]["StackStatus"] = "UPDATE_COMPLETE"
    assert "This is the tool's only app stack there" in _open(aws, Desk((60, CTRL_C)))


# --- This machine ----------------------------------------------------------------------------


@pytest.fixture
def served() -> Iterator[int]:
    """The port of an HTTP server on the loopback address that answers like the app."""

    class Quiet(http.server.BaseHTTPRequestHandler):
        def do_GET(self) -> None:
            self.send_response(503)
            self.end_headers()

        def log_message(self, *_: Any) -> None:
            pass

    server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Quiet)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    yield server.server_port
    server.shutdown()
    server.server_close()


def test_only_an_answer_shows_that_the_app_is_there(
    served: int, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(app_open, "_PROBE_TIMEOUT", 0.2)
    assert Machine().answers(served)
    with socket.socket() as silent:  # accepts, like the plugin of a task that is gone
        silent.bind(("127.0.0.1", 0))
        silent.listen()
        port = silent.getsockname()[1]
        assert not Machine().answers(port)
        assert Machine().port_problem(port) == "is in use"
    assert not Machine().answers(port)
    assert Machine().port_problem(port) == ""


def test_a_port_of_either_loopback_address_is_taken() -> None:
    with socket.socket(socket.AF_INET6) as other:
        try:
            other.setsockopt(socket.IPPROTO_IPV6, socket.IPV6_V6ONLY, 1)
            other.bind(("::1", 0))
        except OSError:
            pytest.skip("no IPv6 here")
        other.listen()
        assert Machine().port_problem(other.getsockname()[1]) == "is in use"


def test_no_browser_is_started_where_there_is_no_display(monkeypatch: pytest.MonkeyPatch) -> None:
    opened: list[str] = []
    monkeypatch.setattr(app_open.webbrowser, "open", opened.append)
    monkeypatch.setattr(app_open.sys, "platform", "linux")
    monkeypatch.delenv("DISPLAY", raising=False)
    monkeypatch.delenv("WAYLAND_DISPLAY", raising=False)
    Machine().browse(URL)
    assert opened == []
    monkeypatch.setenv("DISPLAY", ":0")
    Machine().browse(URL)
    assert opened == [URL]


_PLUGIN = '''#!{python}
import http.server, json, os, sys
if sys.argv[1] == "--version":
    print("1.2.900.0")
    sys.exit()
port = int(json.loads(sys.argv[5])["Parameters"]["localPortNumber"][0])
with open({seen!r}, "w") as fh:
    json.dump([os.getpid(), sys.argv[1:], os.environ[sys.argv[1]]], fh)
try:
    http.server.HTTPServer(("127.0.0.1", port), http.server.SimpleHTTPRequestHandler
                           ).serve_forever()
except KeyboardInterrupt:
    sys.exit(0)
'''


@pytest.mark.skipif(os.name == "nt", reason="the stand-in is a script")
def test_a_real_program_is_started_and_ended(aws: FakeAws, tmp_path: Path) -> None:
    seen, plugin = tmp_path / "seen", tmp_path / "plugin"
    plugin.write_text(_PLUGIN.format(python=sys.executable, seen=str(seen)))
    plugin.chmod(plugin.stat().st_mode | stat.S_IXUSR)
    with socket.socket() as free:
        free.bind(("127.0.0.1", 0))
        port = free.getsockname()[1]

    def ctrl_c(url: str) -> None:
        raise KeyboardInterrupt

    ask = Person(interactive=False)
    open_app(
        session=aws, ask=ask, port=port,
        machine=Machine(which=lambda name: str(plugin), browse=ctrl_c))
    pid, arguments, response = json.loads(seen.read_text())
    assert arguments[0] == "AWS_SSM_START_SESSION_RESPONSE"
    assert json.loads(response)["TokenValue"] == TOKEN and TOKEN not in str(arguments)
    assert f"The app is open at http://localhost:{port}" in ask.text
    with pytest.raises(ProcessLookupError):
        os.kill(pid, 0)
    assert app_open._port_problem(port) == ""
