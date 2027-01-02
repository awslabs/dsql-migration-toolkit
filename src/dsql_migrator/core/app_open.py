# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""The ``open`` command: a deployed app in the browser of this machine.

An app behind a load balancer has an address. Any other one (``AppAccess=session-manager``, and
the single EC2 host) listens where only AWS Systems Manager Session Manager reaches it: a port of
this machine, on the loopback address only, is forwarded to it for as long as the command runs.
Who may do that is decided by IAM (``ssm:StartSession``).

AWS's own program, session-manager-plugin, carries the connection. It is started as the AWS CLI
starts it, so the CLI itself is not needed. The app's task is replaced by every update, and a
session ends by itself after a while without traffic, so the connection is watched and made again.
"""

from __future__ import annotations

import http.client
import json
import os
import re
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import time
import webbrowser
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any, NamedTuple, Optional

from dsql_migrator.core.app_deploy import (
    DENIED,
    FARGATE,
    LOAD_BALANCER,
    PLUGIN,
    AppStack,
    Aws,
    CredentialsError,
    DeployError,
    Operator,
    UsageError,
    access_of,
    app_lines,
    app_task,
    app_url,
    command,
    find_app,
    host_power,
    how_to_install_plugin,
    identify,
    next_step,
    reach_lines,
    session_region,
    stack_outputs,
    stack_parameters,
)

DEFAULT_PORT = 8080
_MORE_PORTS = 100  # how many after the default one are tried when it is in use

_DOCUMENT = "AWS-StartPortForwardingSession"
# What holds the session's token: the plugin reads it from this environment variable of its own
# when it is newer than the version below. An older one takes it only as an argument.
_RESPONSE_VARIABLE = "AWS_SSM_START_SESSION_RESPONSE"
_LAST_WITHOUT_VARIABLE = (1, 2, 497, 0)

_WAIT_MINUTES = 10  # for something to connect to: an update replaces the task in 2 to 4
_POLL_SECONDS = 5.0
_ANSWER_SECONDS = 1.0  # between two looks at a new connection, until the app answers
_WATCH_SECONDS = 15.0  # between two looks at one that works
_PROBE_TIMEOUT = 10.0  # for one answer: an app that loads data can take seconds
_SLOW_SECONDS = 15.0  # without an answer from the app before the operator is told why
# Without an answer, before the connection itself is taken for dead: the plugin can stay after
# its session is gone, as when this machine slept. The app may still be starting at first.
_SILENT_SECONDS = 60.0
_SILENT_AT_FIRST_SECONDS = 180.0
_TRIES = 3  # connections in a row through which the app never answered


# --- This machine ----------------------------------------------------------------------------


def _port_problem(port: int) -> str:
    """Why ``port`` of this machine cannot be used; ``""`` when it can. A browser may take
    ``localhost`` for either loopback address, so neither may belong to another program."""
    for family, host in ((socket.AF_INET, "127.0.0.1"), (socket.AF_INET6, "::1")):
        try:
            with socket.socket(family) as probe:
                probe.settimeout(1)
                if probe.connect_ex((host, port)) == 0:
                    return "is in use"
        except OSError:  # this machine has no IPv6
            continue
    with socket.socket() as probe:
        probe.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        try:
            probe.bind(("127.0.0.1", port))
        except PermissionError:
            return "needs administrator rights"
        except OSError:
            return "is in use"
    return ""


def _answers(port: int) -> bool:
    """Whether the app answers through ``port``. The plugin accepts a connection also when
    nothing is behind it, so only an HTTP answer counts."""
    connection = http.client.HTTPConnection("127.0.0.1", port, timeout=_PROBE_TIMEOUT)
    try:
        connection.request("GET", "/")
        connection.getresponse()
        return True
    except (OSError, http.client.HTTPException):
        return False
    finally:
        connection.close()


def _browse(url: str) -> None:
    """Open ``url`` in the browser, where there is one: without a display, Python may start a
    text browser in this terminal."""
    if sys.platform.startswith("linux") and not (
        os.environ.get("DISPLAY") or os.environ.get("WAYLAND_DISPLAY")
    ):
        return
    try:
        webbrowser.open(url)
    except webbrowser.Error:  # its address was printed
        pass


@dataclass(frozen=True)
class Machine:
    """What ``open`` uses of this machine."""

    which: Callable[[str], Optional[str]] = shutil.which
    run: Callable[..., Any] = subprocess.run
    start: Callable[..., Any] = subprocess.Popen
    browse: Callable[[str], None] = _browse
    port_problem: Callable[[int], str] = _port_problem
    answers: Callable[[int], bool] = _answers
    sleep: Callable[[float], None] = time.sleep
    clock: Callable[[], float] = time.monotonic


def _choose_port(machine: Machine, ask: Operator, port: Optional[int]) -> int:
    if port is not None:
        problem = machine.port_problem(port)
        if problem:
            raise UsageError(
                f"--port {port}: that port of this machine {problem}. Give another one, or leave "
                "--port out to use the next free one."
            )
        return port
    problem = machine.port_problem(DEFAULT_PORT)
    if not problem:
        return DEFAULT_PORT
    for other in range(DEFAULT_PORT + 1, DEFAULT_PORT + 1 + _MORE_PORTS):
        if not machine.port_problem(other):
            ask.say(f"Port {DEFAULT_PORT} of this machine {problem}, so the app opens on {other}.")
            return other
    raise UsageError(
        f"Ports {DEFAULT_PORT} to {DEFAULT_PORT + _MORE_PORTS} of this machine are in use. Give a "
        "free one with --port."
    )


def _takes_variable(machine: Machine, plugin: str) -> bool:
    """Whether this version of the plugin reads the session from its environment."""
    try:
        said = machine.run([plugin, "--version"], capture_output=True, text=True, timeout=10)
    except (OSError, subprocess.SubprocessError):
        return False
    version = re.search(r"\d+(?:\.\d+)+", str(said.stdout))
    return bool(version) and tuple(
        int(part) for part in version[0].split(".")
    ) > _LAST_WITHOUT_VARIABLE


def _stop(process: Any) -> None:
    """End the plugin. An interrupt comes first: the plugin then also ends its session in AWS."""
    interrupted = False
    for end, seconds in (
        (lambda: process.send_signal(signal.SIGINT), 5), (process.terminate, 3), (process.kill, 3),
    ):
        try:
            if process.poll() is not None:
                break
            end()
            process.wait(timeout=seconds)
            break
        except (subprocess.TimeoutExpired, ValueError, OSError):  # Windows has no such signal
            continue
        except KeyboardInterrupt:  # a second Ctrl-C: do not wait for the plugin any more
            interrupted = True
    if interrupted:
        raise KeyboardInterrupt


# --- The command -----------------------------------------------------------------------------


def open_app(
    *, session: Any, ask: Operator, stack_name: Optional[str] = None, region: Optional[str] = None,
    profile: Optional[str] = None, port: Optional[int] = None, browser: bool = True,
    machine: Machine = Machine(),
    now: Callable[[], datetime] = lambda: datetime.now(timezone.utc),
) -> None:
    """Open the app of a deployed stack, and keep the connection to it until Ctrl-C."""
    if port is not None and not 1 <= port <= 65535:
        raise UsageError(f"--port {port} is not a port: give a number from 1 to 65535.")
    aws = Aws(session, session_region(region, session))
    name, stack = find_app(aws, stack_name, "open", ask, profile)
    app = identify(stack)
    state = str(stack.get("StackStatus"))
    if app is None:
        raise DeployError(
            f"The stack {name} has a change set that was never applied, and no app. To deploy it: "
            f"{command('deploy', name, aws.region, profile)}"
        )
    parameters = stack_parameters(stack)
    if access_of(app, parameters) == LOAD_BALANCER:
        outputs = stack_outputs(stack)
        url = app_url(outputs, parameters)
        if not url:
            raise _no_app_yet(name, state, aws.region, profile)
        for line in reach_lines(LOAD_BALANCER, outputs, parameters, ""):
            ask.say(line)
        if browser:
            machine.browse(url)
        return
    plugin = machine.which(PLUGIN)
    if not plugin:
        raise DeployError(
            f"Opening the app needs the program {PLUGIN}, which this machine does not have. "
            f"{how_to_install_plugin()}"
        )
    kind = "AWS::ECS::Service" if app.target == FARGATE else "AWS::EC2::Instance"
    resource = _resource(aws, name, kind)
    if not resource or (app.target == FARGATE and resource.count("/") != 2):
        raise _no_app_yet(name, state, aws.region, profile)
    by_variable = _takes_variable(machine, plugin)
    if not by_variable:
        ask.say(
            f"Note: this version of {PLUGIN} is old: it takes the session's token as an argument, "
            "which other users of this machine can see while the app is open. Update it. "
            f"{how_to_install_plugin()}"
        )
    connection = _Connection(
        aws=aws, ask=ask, machine=machine, app=app, name=name, resource=resource,
        parameters=parameters, profile=profile, plugin=plugin, by_variable=by_variable,
        port=_choose_port(machine, ask, port), browser=browser, now=now,
    )
    ask.say(f"Connecting to the app of {name} through Session Manager. Ctrl-C stops it.")
    try:
        connection.keep()
    except KeyboardInterrupt:
        ask.say("")
        ask.say(
            "The connection is closed. The app goes on running in AWS."
            if connection.opened else "Stopped. Nothing in AWS was changed."
        )


def _resource(aws: Aws, stack: str, kind: str) -> str:
    """The physical ID of the stack's resource of that type; ``""`` before it is made.

    Someone who may only open the app has the few permissions the deployment guide lists. This
    action is one of them, and the one behind ``status``, ListStackResources, is not."""
    rows = aws.call(
        "cloudformation", "describe_stack_resources", "read the stack's resources",
        StackName=stack,
    ).get("StackResources") or ()
    return next((str(r.get("PhysicalResourceId") or "") for r in rows
                 if r.get("ResourceType") == kind), "")


def _no_app_yet(name: str, state: str, region: str, profile: Optional[str]) -> DeployError:
    what = f"The stack {name} is {state}, and has no app to open."
    return DeployError(f"{what} {next_step(state, name, region, profile)}".rstrip())


class _Target(NamedTuple):
    """What Session Manager connects to; without an ``id``, ``why`` there is nothing yet."""

    id: str
    why: str = ""


class _Plugin(NamedTuple):
    """The running plugin with one session."""

    process: Any
    output: Any  # the file it writes to
    token: str

    def last_words(self) -> str:
        """The end of what it wrote."""
        with self.output as file:
            file.seek(0)
            text = file.read().decode("utf-8", "replace")
        if self.token:
            text = text.replace(self.token, "***")
        return "\n".join([line.rstrip() for line in text.splitlines() if line.strip()][-5:])


@dataclass
class _Connection:
    """The forwarded port, for as long as the command runs."""

    aws: Aws
    ask: Operator
    machine: Machine
    app: AppStack
    name: str
    resource: str  # the ECS service's ARN, or the EC2 instance's ID
    parameters: Mapping[str, str]
    profile: Optional[str]
    plugin: str
    by_variable: bool
    port: int
    browser: bool
    now: Callable[[], datetime]
    opened: bool = False  # the app answered at least once

    @property
    def url(self) -> str:
        return f"http://localhost:{self.port}"

    def keep(self) -> None:
        """Connect, and again each time the connection is lost, until Ctrl-C."""
        unanswered = 0
        while True:
            target, plugin = self._connect()
            try:
                answered = self._watch(target, plugin.process)
            finally:
                try:
                    _stop(plugin.process)
                finally:
                    last_words = plugin.last_words()
            unanswered = 0 if answered else unanswered + 1
            if unanswered == _TRIES:
                raise DeployError("\n".join([
                    f"The app does not answer through Session Manager (tried {_TRIES} times).",
                    *([f"{PLUGIN} said:", last_words] if last_words else []),
                    *self._state(),
                ]))
            self.machine.sleep(_ANSWER_SECONDS)

    def _connect(self) -> tuple[str, _Plugin]:
        """What to connect to, and the plugin with a session to it. Waits while there is nothing
        to connect to."""
        until, told = self.machine.clock() + _WAIT_MINUTES * 60, ""
        while True:
            try:
                target = self._target()
                if target.id:
                    return target.id, self._start(target.id)
                why = target.why
            except DeployError as exc:
                if exc.code == "TargetNotConnected":
                    why = (
                        "Session Manager has no connection to the app yet. Its agent needs a way "
                        "to AWS: a NAT gateway or a public IP address, or a VPC endpoint for "
                        f"{'ssmmessages' if self.app.target == FARGATE else 'ssm and ssmmessages'}."
                    )
                elif isinstance(exc, CredentialsError) or exc.code in DENIED or not self.opened:
                    raise
                else:  # it was open before: the network of this machine may be away for a while
                    why = str(exc)
            if self.machine.clock() >= until:
                raise DeployError(
                    "\n".join([f"Stopped after {_WAIT_MINUTES} minutes. {why}", *self._state()])
                )
            if not told:
                for line in self._state():
                    self.ask.say(line)
            if why != told:
                self.ask.say(f"{why} Waiting, for up to {_WAIT_MINUTES} minutes.")
                told = why
            self.machine.sleep(_POLL_SECONDS)

    def _target(self) -> _Target:
        if self.app.target != FARGATE:
            power = host_power(self.aws, self.resource)
            if power == "pending":
                return _Target("", "The host is starting.")
            if power != "running":
                raise DeployError("\n".join(self._state()) or f"The host is {power}.")
            return _Target(self.resource)
        task = app_task(self.aws, self.resource)
        if task is None:
            return _Target("", "No task of the app runs.")
        if not task.runtime_id:
            return _Target("", "The app's task is starting.")
        if task.agent != "RUNNING":
            return _Target("", "Session Manager's agent in the app's task is not running yet.")
        if task.health != "HEALTHY":  # a session made before the app listens would stay deaf
            return _Target("", "The app in its task does not answer yet.")
        return _Target(f"ecs:{self.resource.split('/')[1]}_{task.task_id}_{task.runtime_id}")

    def _start(self, target: str) -> _Plugin:
        # Nothing holds the port while this waits for the app. Another program that took it
        # would answer in the app's place.
        problem = self.machine.port_problem(self.port)
        if problem:
            raise DeployError(f"Port {self.port} of this machine {problem}.")
        request = {
            "Target": target,
            "DocumentName": _DOCUMENT,
            "Parameters": {
                "portNumber": [self.parameters.get("AppPort") or "8080"],
                "localPortNumber": [str(self.port)],
            },
        }
        answer = self.aws.call("ssm", "start_session", "open a session to the app", **request)
        # The token in it opens the session: it goes to the plugin and nowhere else.
        response = json.dumps({k: answer.get(k) for k in ("SessionId", "TokenValue", "StreamUrl")})
        environment = dict(os.environ)
        if self.by_variable:
            environment[_RESPONSE_VARIABLE] = response
        arguments = [
            self.plugin, _RESPONSE_VARIABLE if self.by_variable else response, self.aws.region,
            "StartSession", self.profile or "", json.dumps(request),
            self.aws.client("ssm").meta.endpoint_url,
        ]
        output = tempfile.TemporaryFile()
        try:
            process = self.machine.start(
                arguments, env=environment, stdin=subprocess.DEVNULL, stdout=output,
                stderr=subprocess.STDOUT,
            )
        except OSError as exc:
            output.close()
            raise DeployError(f"{PLUGIN} could not be started: {exc.strerror or exc}.") from exc
        return _Plugin(process, output, str(answer.get("TokenValue") or ""))

    def _watch(self, target: str, process: Any) -> bool:
        """Until the connection is lost: whether the app ever answered through it. The plugin
        may end. When the task is replaced it stays instead, and goes on accepting connections
        that nothing answers. One slow answer means nothing: an app that loads data can be busy.
        """
        clock = self.machine.clock
        answered = quiet = told = False
        last = looked = clock()
        while True:
            try:
                process.wait(timeout=_WATCH_SECONDS if answered and not quiet else _ANSWER_SECONDS)
                return answered
            except subprocess.TimeoutExpired:
                pass
            quiet = not self.machine.answers(self.port)
            if not quiet:
                if not answered:
                    self._say_open()
                answered, last = True, clock()
                continue
            silent = clock() - last
            if silent >= (_SILENT_SECONDS if answered else _SILENT_AT_FIRST_SECONDS):
                return answered
            if silent >= _SLOW_SECONDS and not (answered or told):
                told = True
                for line in self._state():
                    self.ask.say(line)
                self.ask.say("Connected, and waiting for the app to answer.")
            if clock() - looked >= _WATCH_SECONDS:  # the app's task may be another one by now
                looked = clock()
                try:
                    if self._target().id != target:
                        return answered
                except DeployError:  # not known: the silence decides
                    pass

    def _say_open(self) -> None:
        if self.opened:
            self.ask.say(f"The connection was lost, and is there again: {self.url}")
            return
        self.opened = True
        self.ask.say(f"The app is open at {self.url}")
        self.ask.say(
            "Keep this command running while you use it. Ctrl-C closes the connection; the app "
            "goes on running in AWS."
        )
        if self.browser:
            self.machine.browse(self.url)

    def _state(self) -> list[str]:
        """What ``status`` says of the app."""
        try:
            return app_lines(
                self.aws, self.name, self.app, self.parameters, self.profile, self.now()
            )
        except DeployError:
            return []

