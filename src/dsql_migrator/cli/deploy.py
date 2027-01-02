# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""The ``deploy``, ``open``, ``status`` and ``destroy`` commands: options, config file and terminal.

What they do is :mod:`dsql_migrator.core.app_deploy` and, for ``open``,
:mod:`dsql_migrator.core.app_open`. None of these modules imports the web UI.
"""

from __future__ import annotations

import argparse
import json
import os
import shutil
import signal
import sys
from collections.abc import Callable, Mapping, Sequence
from dataclasses import replace
from pathlib import Path
from typing import Any, Optional

from dsql_migrator.core import app_deploy, app_open
from dsql_migrator.core.app_deploy import DeployError, DeployRequest, UsageError

CONFIG_FILE = "deploy.toml"

# Every option a config file can hold, by its option name, with the type of its value.
# --yes, --dry-run and --config belong to one run, not to a deployment.
_OPTIONS: dict[str, type] = {
    "target": str, "stack-name": str, "region": str, "profile": str, "dsql": str,
    "source": str, "vpc-id": str, "source-cidr": str, "source-port": int, "certificate": str,
    "access": str, "self-signed": bool, "public": bool, "admin-email": str, "domain": str,
    "allow-cidr": str,
    "ai": bool, "subnets": list, "alb-subnets": list,
}

# What a command that does not say which stack it means takes from ./deploy.toml.
_WHICH_STACK = ("stack-name", "region", "target", "profile")

_FROM_FILE = (
    "Without --stack-name and --region, they come from ./deploy.toml, which the first deploy "
    "writes{}. An exported AWS_REGION that names another region wins over it."
)

# The first options, given on the command line, replace the second ones in the config file.
_EITHER_OR = (
    (("source",), ("vpc-id", "source-cidr", "source-port")),
    (("vpc-id", "source-cidr"), ("source",)),
    (("certificate",), ("self-signed",)),
    (("self-signed",), ("certificate",)),
)

# The options an empty value clears on a deployed stack; for any other one it is a mistake.
_CLEARABLE = ("admin-email", "domain", "source-cidr")

# The parameters that a flag stands for; public = false in a file stands for the first only.
_FLAG_PARAMETERS = {"public": ("AlbScheme", "EnableCognitoAuth"), "ai": ("EnableAiAssist",)}


class Terminal:
    """The :class:`~dsql_migrator.core.app_deploy.Operator` on stdin and stdout."""

    def __init__(self, *, yes: bool = False) -> None:
        self.interactive = not yes and sys.stdin.isatty()

    def say(self, text: str) -> None:
        print(text, flush=True)

    def type_name(self, question: str) -> str:
        try:
            return input(f"{question} ").strip()
        except EOFError:
            return ""

    def confirm(self, question: str) -> bool:
        return self.type_name(f"{question} [y/N]").lower() in ("y", "yes")

    def choose(self, question: str, options: Sequence[str]) -> int:
        self.say(question)
        for number, option in enumerate(options, 1):
            self.say(f"  {number}. {option}")
        while True:
            answer = self.type_name(f"Number (1-{len(options)}), or Enter to stop:")
            if not answer:
                raise app_deploy.Declined("Stopped: nothing was deployed.")
            if answer.isdecimal() and 1 <= int(answer) <= len(options):
                return int(answer) - 1


def add_parsers(subparsers: Any) -> None:
    """Add the four commands to the program's parser."""
    parser = subparsers.add_parser(
        "deploy",
        help="Deploy the app to AWS, or update it.",
        description=(
            "Deploy the app to AWS, or update a deployed one. Give the Aurora DSQL cluster and "
            "the source database, or choose them from a list of the region's; the VPC, subnets, "
            "security group and port are found from them. The changes are shown before anything "
            "is created."
        ),
        epilog=(
            f"Example: {app_deploy.LAUNCH} deploy --dsql <cluster ARN> --source <RDS identifier>"
        ),
        allow_abbrev=False,
    )
    parser.set_defaults(func=_cmd_deploy)
    basic = parser.add_argument_group("what to connect")
    basic.add_argument("--dsql", help="Aurora DSQL cluster ARN, endpoint or identifier")
    basic.add_argument(
        "--source", help="source RDS/Aurora instance or cluster identifier, or its endpoint"
    )
    basic.add_argument("--vpc-id", help="VPC to run in, for a source that is not in RDS")
    basic.add_argument("--source-cidr", help="address range of a source that is not in RDS")
    basic.add_argument("--source-port", type=int, help="port of a source that is not in RDS")
    where = parser.add_argument_group("where to deploy")
    where.add_argument(
        "--target", choices=sorted(app_deploy.APP_STACKS, reverse=True),
        help="ECS Fargate (default) or a single EC2 host",
    )
    where.add_argument(
        "--stack-name",
        help="default: " + " or ".join(s.default_name for s in app_deploy.APP_STACKS.values()),
    )
    _add_session_options(where, "the cluster's, else AWS_REGION, else the profile's")
    where.add_argument(
        "--subnets", type=_ids, metavar="ID,ID", help="subnets the app runs in"
    )
    where.add_argument(
        "--alb-subnets", type=_ids, metavar="ID,ID", help="subnets of the load balancer"
    )
    access = parser.add_argument_group(
        "who can open it (ECS Fargate)",
        "Without any of these, a new app has no load balancer and no address: the open command "
        "opens it for whoever IAM lets start a Session Manager session to it. The options after "
        "--access are for a load balancer, and each of them asks for one.",
    )
    access.add_argument(
        "--access", choices=(app_deploy.SESSION_MANAGER, app_deploy.LOAD_BALANCER),
        help="through Session Manager, or at the HTTPS address of a load balancer; on a deployed "
        "app, change it to the other one",
    )
    access.add_argument(
        "--allow-cidr", help="range that can open the app (default: the VPC's own range)"
    )
    access.add_argument("--certificate", metavar="ARN", help="ACM certificate for HTTPS")
    access.add_argument(
        "--self-signed", action="store_true", default=None,
        help="use a self-signed TEST certificate (browsers warn), creating it if needed",
    )
    access.add_argument(
        "--public", action="store_true", default=None,
        help="put it on the internet, behind a Cognito sign-in (needs --certificate and "
        "--admin-email)",
    )
    access.add_argument("--admin-email", help="first user of the Cognito sign-in")
    access.add_argument("--domain", help="your own DNS name for the app")
    more = parser.add_argument_group("more")
    more.add_argument(
        "--ai", action="store_true", default=None, help="turn on AI assist (Amazon Bedrock)"
    )
    more.add_argument(
        "--set", action="append", default=[], metavar="PARAMETER=VALUE",
        help="set any other parameter of the CloudFormation template (repeatable)",
    )
    more.add_argument(
        "--tag", action="append", default=[], metavar="KEY=VALUE",
        help="tag the stack and its resources, and the CDC stack that the app creates "
        "(repeatable; on a deployed app, the other tags stay)",
    )
    more.add_argument("--config", metavar="FILE", help="read these options from a TOML file")
    more.add_argument("--yes", action="store_true", help="do not ask; stop where it is unclear")
    more.add_argument("--dry-run", action="store_true", help="show the changes, apply none")

    parser = subparsers.add_parser(
        "open", help="Open a deployed app in the browser.", allow_abbrev=False,
        description=(
            "Open a deployed app in the browser. Without a load balancer, this forwards a port of "
            f"this machine to the app for as long as it runs; that needs {app_deploy.PLUGIN}, and "
            f"not the AWS CLI. {_FROM_FILE.format('')}"
        ),
    )
    parser.set_defaults(func=_cmd_open)
    _add_stack_options(parser)
    parser.add_argument(
        "--port", type=int,
        help=f"port of this machine (default: {app_open.DEFAULT_PORT}, or the next free one)",
    )
    parser.add_argument(
        "--no-browser", action="store_true", help="print the address only"
    )

    parser = subparsers.add_parser(
        "status", help="Show a deployed app's state and address.", allow_abbrev=False,
        description=f"Show a deployed app's state and address. {_FROM_FILE.format('')}",
    )
    parser.set_defaults(func=_cmd_status)
    _add_stack_options(parser)

    parser = subparsers.add_parser(
        "destroy", help="Delete a deployed app (not the CDC infrastructure or any data).",
        allow_abbrev=False,
        description=(
            "Delete a deployed app (not the CDC infrastructure or any data). "
            + _FROM_FILE.format(", unless --yes is given")
        ),
    )
    parser.set_defaults(func=_cmd_destroy)
    _add_stack_options(parser)
    parser.add_argument("--yes", action="store_true", help="do not ask for the stack's name")


def _add_session_options(parser: Any, region_default: str) -> None:
    parser.add_argument("--region", help=f"AWS region (default: {region_default})")
    parser.add_argument("--profile", help="AWS named profile")


def _add_stack_options(parser: Any) -> None:
    parser.add_argument(
        "--stack-name", help=f"default: {app_deploy.APP_STACKS['fargate'].default_name}"
    )
    _add_session_options(parser, "AWS_REGION, else the profile's")


def _ids(text: str) -> list[str]:
    return [part.strip() for part in text.split(",") if part.strip()]


# --- Options and config file -----------------------------------------------------------------


def read_config(path: str) -> dict[str, Any]:
    """The config file's options, by option name, with ``set`` and ``tags`` as tables."""
    try:
        import tomllib
    except ModuleNotFoundError:  # Python 3.10
        import tomli as tomllib
    try:
        with open(path, "rb") as fh:
            data = tomllib.load(fh)
    except OSError as exc:
        raise UsageError(f"--config {path}: {exc.strerror or exc}.") from exc
    except UnicodeDecodeError as exc:
        raise UsageError(f"--config {path} has to be UTF-8 text.") from exc
    except tomllib.TOMLDecodeError as exc:
        raise UsageError(f"--config {path} is not valid TOML: {exc}.") from exc
    options: dict[str, Any] = {}
    for key, value in data.items():
        if key == "set":
            if not isinstance(value, dict) or any(
                not isinstance(v, (str, int, float)) for v in value.values()
            ):
                raise UsageError(
                    f"{path}: set is a table of template parameters, such as [set] and then "
                    "ContainerCpu = 4096 and ContainerMemory = 8192."
                )
            options["set"] = {
                k: str(v).lower() if isinstance(v, bool) else str(v) for k, v in value.items()
            }
            continue
        if key == "tags":
            if not isinstance(value, dict) or any(not isinstance(v, str) for v in value.values()):
                raise UsageError(
                    f'{path}: tags is a table of text, such as [tags] and then team = "data".'
                )
            options["tags"] = value
            continue
        kind = _OPTIONS.get(key)
        if kind is None:
            raise UsageError(
                f"{path}: unknown option {key}. A config file takes: "
                f"{', '.join(sorted(_OPTIONS))}, and the tables [set] and [tags]."
            )
        if kind is list and isinstance(value, str):
            value = _ids(value)
        if type(value) is not kind or (
            kind is list and any(not isinstance(item, str) for item in value)
        ):
            wanted = {str: "text", int: "a number", bool: "true or false",
                      list: "a list of subnet IDs"}[kind]
            raise UsageError(f"{path}: {key} has to be {wanted}.")
        options[key] = value
    if options.get("target", app_deploy.FARGATE) not in app_deploy.APP_STACKS:
        raise UsageError(f"{path}: target is fargate or ec2.")
    return options


def _parse_pairs(option: str, items: Sequence[str], form: str) -> dict[str, str]:
    values: dict[str, str] = {}
    for item in items:
        name, equals, value = item.partition("=")
        if not equals or not name.strip():
            raise UsageError(f"{option} {item!r}: write it as {form}.")
        values[name.strip()] = value.strip()
    return values


def _without_aliases(options: Mapping[str, Any], target: str, where: str) -> dict[str, Any]:
    """``options`` with each ``set`` parameter that has its own option moved to that option."""
    options = dict(options)
    parameters = dict(options.pop("set", {}))
    for parameter, option in app_deploy.set_aliases(target).items():
        if parameter not in parameters:
            continue
        value: Any = parameters.pop(parameter)
        if option in ("subnets", "alb-subnets"):
            value = _ids(value)
        elif option == "source-port":
            if not value.isdecimal():
                raise UsageError(f"{where}{parameter} has to be a number.")
            value = int(value)
        if option in options and options[option] != value:
            raise UsageError(
                f"{where}{parameter} and {option} say different things. Give one of them."
            )
        options[option] = value
    options["set"] = parameters
    return options


def merge_options(
    given: Mapping[str, Any], config: Mapping[str, Any], config_name: str = ""
) -> DeployRequest:
    """One request from the command line's options and the config file's; the command line
    wins, also where its option rules out another one in the file."""
    target = given.get("target") or config.get("target") or app_deploy.FARGATE
    tags = {**config.get("tags", {}), **given.get("tags", {})}
    first = _without_aliases(given, target, "--set ")
    second = _without_aliases(config, target, f"{config_name} [set] ")
    first_set, second_set = first.pop("set"), second.pop("set")
    first.pop("tags", None)
    second.pop("tags", None)
    for one, other in _EITHER_OR:
        if any(first.get(o) for o in one):
            for option in other:
                second.pop(option, None)
    # How the app is opened, too: the command line's word on it rules out the file's.
    if first.get("access") == app_deploy.SESSION_MANAGER:
        for option in app_deploy.LOAD_BALANCER_OPTIONS:
            second.pop(option, None)
        for parameter in app_deploy.LOAD_BALANCER_PARAMETERS:
            second_set.pop(parameter, None)
    elif app_deploy.load_balancer_options(first, first_set) and (
        second.get("access") == app_deploy.SESSION_MANAGER
    ):
        del second["access"]
    if first.get("source") or first.get("source-cidr"):  # the file's are another source's
        for parameter in ("SourceDbSecurityGroupId", "SourceDbHost", "SourceDbEngine"):
            second_set.pop(parameter, None)
    for flag, parameters in _FLAG_PARAMETERS.items():
        if first.get(flag):
            for parameter in parameters:
                second_set.pop(parameter, None)
        elif any(p in first_set for p in (parameters if second.get(flag) else parameters[:1])):
            second.pop(flag, None)
    merged = {**second, **first}
    origins = {o: f"{config_name} {o}" for o in second} | {o: f"--{o}" for o in first}
    origins |= {f"set.{p}": f"{config_name} [set]" for p in second_set}
    origins |= {f"set.{p}": "--set" for p in first_set}
    for option, value in merged.items():
        if value in ("", []) and option not in _CLEARABLE:
            raise UsageError(f"{origins[option]} is empty. Give it a value, or leave it out.")
    fields: dict[str, Any] = {
        option.replace("-", "_"): tuple(value) if isinstance(value, list) else value
        for option, value in merged.items()
    }
    fields["target"] = target
    return DeployRequest(
        **fields, set={**second_set, **first_set}, tags=tags, origins=origins
    )


def write_config(path: Path, inputs: Mapping[str, Any]) -> bool:
    """Write a first deploy's inputs as a config file, unless there is a file already."""
    lines = [
        "# Written by dsql-migration-toolkit deploy: the inputs of this deployment.",
        "# open, status, destroy and deploy read from it which stack is meant, unless told.",
        f"# To update with all of it: {app_deploy.LAUNCH} deploy --config {path.name}",
    ]
    inputs = dict(inputs)
    tables = {name: inputs.pop(name, {}) for name in ("set", "tags")}
    # A JSON string, number, boolean or list of strings is also its TOML form.
    lines += [f"{k} = {json.dumps(v, ensure_ascii=False)}" for k, v in inputs.items()]
    for name, table in tables.items():
        if table:  # a tag's key is not always a bare TOML key, and a quoted one always is one
            lines += ["", f"[{name}]", *(
                f"{k if k.isidentifier() and k.isascii() else json.dumps(k, ensure_ascii=False)}"
                f" = {json.dumps(v, ensure_ascii=False)}" for k, v in table.items()
            )]
    try:
        with path.open("x", encoding="utf-8") as fh:
            fh.write("\n".join(lines) + "\n")
    except FileExistsError:
        return False
    return True


def last_deploy(args: argparse.Namespace, say: Callable[[str], None]) -> dict[str, Any]:
    """Which stack ``./deploy.toml``, the file a first deploy writes, is about: its name, region,
    target and profile. ``{}`` when the command line names a stack or a region itself, an
    exported AWS_REGION names another region, or there is no such file."""
    path = Path(CONFIG_FILE)
    if args.stack_name or args.region or not path.is_file():
        return {}
    try:
        config = read_config(str(path))
    except UsageError as exc:  # it may be another program's
        say(f"./{path} is not used: {str(exc).removeprefix('--config ')}")
        return {}
    found = {option: config[option] for option in _WHICH_STACK if option in config}
    target = found.setdefault("target", app_deploy.FARGATE)
    if not {"stack-name", "region"} & set(found) or getattr(args, "target", None) not in (
        None, target
    ):
        return {}
    name = found.setdefault("stack-name", app_deploy.APP_STACKS[target].default_name)
    exported = os.environ.get("AWS_REGION") or os.environ.get("AWS_DEFAULT_REGION")
    if exported and found.get("region", exported) != exported:  # the stack of another app
        say(
            f"./{path} is not used: it is about the stack {name} in {found['region']}, and "
            f"AWS_REGION is {exported}."
        )
        return {}
    if args.profile or os.environ.get("AWS_PROFILE"):
        found["profile"] = args.profile or os.environ["AWS_PROFILE"]
    region = f" in {found['region']}" if "region" in found else ""
    profile = f", profile {found['profile']}" if "profile" in found else ""
    say(
        f"From ./{path}: the stack {name}{region}{profile}. For another one, give --stack-name "
        "and --region."
    )
    return found


def _stop_for_another_stack(last: Mapping[str, Any], args: argparse.Namespace) -> None:
    """With --yes nobody sees which stack the file means, so the file may only name the one
    that the command would update without it."""
    try:
        region = app_deploy.session_region(None, _session(last.get("profile")))
    except UsageError:  # without the file there is no region, so no other stack either
        region = last.get("region")
    default = app_deploy.APP_STACKS[args.target or app_deploy.FARGATE].default_name
    name, where = last["stack-name"], last.get("region", region)
    if (name, where) != (default, region):
        raise UsageError(
            f"./{CONFIG_FILE} names the stack {name} in {where}, not {default} in {region}. With "
            f"--yes, say which one to update, such as: --stack-name {name} --region {where}"
        )


# --- Commands --------------------------------------------------------------------------------


def _session(profile: Optional[str]) -> Any:
    from dsql_migrator.core.aws_session import build_session

    try:
        return build_session(profile)
    except Exception as exc:  # noqa: BLE001 - botocore's ProfileNotFound and config errors
        raise UsageError(f"The AWS session could not be started: {exc}") from exc


def _run(action: Any) -> int:
    """Run a command; its failure is a message and an exit code, not a traceback."""
    try:
        action()
        return 0
    except DeployError as exc:
        print(f"{'' if isinstance(exc, app_deploy.Declined) else 'Error: '}{exc}", file=sys.stderr)
        return exc.exit_code
    except KeyboardInterrupt:
        print("\nStopped: nothing was applied.", file=sys.stderr)
        return 1


def _cmd_deploy(args: argparse.Namespace) -> int:
    def action() -> None:
        config = read_config(args.config) if args.config else {}
        given = {
            option: value
            for option in _OPTIONS
            if (value := getattr(args, option.replace("-", "_"))) is not None
        }
        given["set"] = _parse_pairs("--set", args.set, "Parameter=Value")
        given["tags"] = _parse_pairs("--tag", args.tag, "Key=Value")
        request = merge_options(given, config, Path(args.config).name if args.config else "")
        terminal = Terminal(yes=args.yes)
        if not (args.config or request.dsql or request.source):  # an update
            last = last_deploy(args, terminal.say)
            if last:
                terminal.say(
                    f"Its other inputs are read only with: {app_deploy.LAUNCH} deploy --config "
                    f"{CONFIG_FILE}"
                )
                if args.yes:
                    _stop_for_another_stack(last, args)
            request = merge_options(given, last, CONFIG_FILE)
        request = replace(request, yes=args.yes, dry_run=args.dry_run)
        result = app_deploy.deploy(request, session=_session(request.profile), ask=terminal)
        if result.created and not args.config:
            path = Path(CONFIG_FILE)
            try:
                if write_config(path, result.inputs):
                    terminal.say(
                        f"Wrote these inputs to ./{path} (no secrets). To update with them: "
                        f"{app_deploy.LAUNCH} deploy --config {path}"
                    )
            except OSError as exc:  # the deploy itself succeeded
                terminal.say(f"Could not write ./{path}: {exc.strerror or exc}")
        if result.can_open and terminal.interactive and shutil.which(app_deploy.PLUGIN):
            _offer_to_open(terminal, result.inputs)

    return _run(action)


def _offer_to_open(terminal: Terminal, inputs: Mapping[str, Any]) -> None:
    """Open the app that was just deployed, if that is wanted. The deploy itself succeeded, so
    nothing that goes wrong here is its failure."""
    try:
        if terminal.confirm("Open the app now?"):
            _open(
                terminal, stack_name=inputs["stack-name"], region=inputs["region"],
                profile=inputs.get("profile"),
            )
    except DeployError as exc:
        terminal.say(f"The app is deployed, but it was not opened: {exc}")
    except KeyboardInterrupt:
        terminal.say("")


def _open(terminal: Terminal, *, profile: Optional[str], **options: Any) -> None:
    """``open_app``, which also ends cleanly, with the plugin it started, when this program is
    told to end or its terminal is closed."""

    def end(*_: Any) -> None:
        raise KeyboardInterrupt

    # Windows has no SIGHUP, and nohup ignores it.
    signals = [getattr(signal, name, None) for name in ("SIGTERM", "SIGHUP")]
    signals = [s for s in signals if s and signal.getsignal(s) is signal.SIG_DFL]
    for number in signals:
        signal.signal(number, end)
    try:
        app_open.open_app(session=_session(profile), ask=terminal, profile=profile, **options)
    finally:
        for number in signals:
            signal.signal(number, signal.SIG_DFL)


def _cmd_open(args: argparse.Namespace) -> int:
    def action() -> None:
        terminal = Terminal()
        last = last_deploy(args, terminal.say)
        _open(
            terminal, profile=args.profile or last.get("profile"),
            stack_name=args.stack_name or last.get("stack-name"),
            region=args.region or last.get("region"),
            port=args.port, browser=not args.no_browser,
        )

    return _run(action)


def _cmd_status(args: argparse.Namespace) -> int:
    def action() -> None:
        terminal = Terminal()
        last = last_deploy(args, terminal.say)
        profile = args.profile or last.get("profile")
        app_deploy.status(
            session=_session(profile), ask=terminal, profile=profile,
            stack_name=args.stack_name or last.get("stack-name"),
            region=args.region or last.get("region"),
        )

    return _run(action)


def _cmd_destroy(args: argparse.Namespace) -> int:
    def action() -> None:
        terminal = Terminal(yes=args.yes)
        # Not with --yes: nobody would see which stack the file means before it is deleted.
        last = {} if args.yes else last_deploy(args, terminal.say)
        profile = args.profile or last.get("profile")
        app_deploy.destroy(
            session=_session(profile), ask=terminal, profile=profile, yes=args.yes,
            stack_name=args.stack_name or last.get("stack-name"),
            region=args.region or last.get("region"),
        )

    return _run(action)
