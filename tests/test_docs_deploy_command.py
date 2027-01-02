# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""The deployment guides and READMEs name only options the deploy command really has.

``deploy``, ``status`` and ``destroy`` are described in three languages, by hand. An option
renamed in the parser, or a template parameter renamed under ``--set``, would leave every guide
telling the reader to type something the command refuses.
"""

from __future__ import annotations

import argparse
import re
import shlex
from pathlib import Path

import pytest

from dsql_migrator.cli.deploy import merge_options, read_config
from dsql_migrator.cli.main import build_parser
from dsql_migrator.core.app_deploy import APP_STACKS, EC2, FARGATE, load_template
from tests._deploy_docs import deploy_docs

_ROOT = Path(__file__).resolve().parents[1]
_GUIDES = ["deploy/DEPLOYMENT.md", "deploy/DEPLOYMENT.ko.md", "deploy/DEPLOYMENT.ja.md"]
_READMES = ["README.md", "README.ko.md", "README.ja.md"]
_COMMANDS = ("deploy", "open", "status", "destroy")

#: Options the guides name on their own that belong to ``aws cloudformation deploy``.
_AWS_OPTIONS = {"--parameter-overrides", "--no-execute-changeset", "--template-file"}

_FENCE = re.compile(r"^```(\w*)\n(.*?)^```", re.M | re.S)
_OPTION = re.compile(r"(?<![\w-])--[a-z][a-z0-9-]*")


def _read(name: str) -> str:
    """A guide comes with its reference: either may name an option of the command."""
    if name in _GUIDES:
        return deploy_docs(name.removeprefix("deploy/"))
    return (_ROOT / name).read_text(encoding="utf-8")


def _text(name: str) -> str:
    """The document without quote prefixes, so a block inside a callout reads like any other."""
    return re.sub(r"(?m)^ {0,3}> ?", "", _read(name))


def _options(command: str) -> set[str]:
    subparsers = next(
        a for a in build_parser()._actions if isinstance(a, argparse._SubParsersAction)
    )
    return {o for a in subparsers.choices[command]._actions for o in a.option_strings}


def _commands(text: str) -> list[list[str]]:
    """The arguments of every ``dsql-migration-toolkit <deploy|status|destroy>`` shown."""
    shown = [m[2].replace("\\\n", " ") for m in _FENCE.finditer(text) if m[1] == "bash"]
    lines = [line for block in shown for line in block.splitlines()]
    lines += [" ".join(span.split()) for span in re.findall(r"`([^`]+)`", _FENCE.sub("", text))]
    found = []
    for line in lines:
        match = re.match(r"(?:uv run )?dsql-migration-toolkit ((?:%s)\b.*)" % "|".join(_COMMANDS), line)
        if match:
            found.append(shlex.split(match[1], comments=True))
    return found


def _spans(text: str) -> list[tuple[str, str]]:
    """``(command, span)`` for each inline span that is an option, or a command and its options."""
    found = []
    for raw in re.findall(r"`([^`]+)`", _FENCE.sub("", text)):
        span = " ".join(raw.split())
        first = span.split()[0] if span.split() else ""
        if first.startswith("--"):
            found.append(("", span))
        elif first in _COMMANDS and "--" in span:
            found.append((first, span))
    return found


@pytest.mark.parametrize("name", _GUIDES + _READMES)
def test_every_command_shown_parses(name: str, capsys: pytest.CaptureFixture[str]) -> None:
    commands = _commands(_text(name))
    # Guide: each of the commands, and both targets. README: deploy, once per target, and open.
    assert {c[0] for c in commands} == (set(_COMMANDS) if name in _GUIDES else {"deploy", "open"})
    if name in _READMES:  # a command that does not say its target reads as either one
        deploys = [c for c in commands if c[0] == "deploy"]
        assert ["--target" in c for c in deploys] == [False, True], name
    for arguments in commands:
        try:
            build_parser().parse_args(arguments)
        except SystemExit:
            pytest.fail(f"{name}: {' '.join(arguments)}: {capsys.readouterr().err}")


@pytest.mark.parametrize("name", _GUIDES + _READMES)
def test_every_option_named_in_the_text_exists(name: str) -> None:
    anywhere = set().union(*map(_options, _COMMANDS)) | _AWS_OPTIONS
    spans = _spans(_text(name))
    # The READMEs name their options in the commands only (parsed above).
    assert len(spans) >= (30 if name in _GUIDES else 0), (name, len(spans))
    for command, span in spans:
        known = _options(command) if command else anywhere
        unknown = set(_OPTION.findall(span)) - known
        assert not unknown, (name, span, unknown)


@pytest.mark.parametrize("name", _GUIDES)
def test_every_parameter_given_to_set_is_in_the_template(name: str) -> None:
    text = _text(name)
    parameters = {t: set(load_template(APP_STACKS[t]).parameters) for t in (FARGATE, EC2)}
    at = list(re.finditer(r"--set (\w+)=", text))
    assert len(at) >= 8, (name, len(at))
    for match in at:
        section = re.findall(r"^## .*$", text[: match.start()], re.M)[-1]
        target = EC2 if "EC2" in section else FARGATE
        assert match[1] in parameters[target], (name, target, match[1])


@pytest.mark.parametrize("name", _GUIDES)
def test_the_config_file_example_is_accepted(name: str, tmp_path: Path) -> None:
    (example,) = [m[2] for m in _FENCE.finditer(_text(name)) if m[1] == "toml"]
    path = tmp_path / "deploy.toml"
    path.write_text(example, encoding="utf-8")
    config = read_config(str(path))
    merge_options({}, config, "deploy.toml")
    assert {"--" + key for key in config if key not in ("set", "tags")} <= _options("deploy")
    assert set(config["set"]) <= set(load_template(APP_STACKS[FARGATE]).parameters)


@pytest.mark.parametrize("names", [_GUIDES, _READMES], ids=["guides", "readmes"])
def test_the_three_languages_name_the_same_options_and_commands(names: list[str]) -> None:
    def shape(name: str) -> tuple[list[list[str]], list[str]]:
        text = _text(name)
        blank = lambda s: re.sub(r"<[^>]*>", "<>", s)  # noqa: E731 - placeholders are translated
        # The word order of a sentence differs, so the spans are compared as a sorted list.
        return ([[blank(a) for a in c] for c in _commands(text)],
                sorted(blank(s) for _, s in _spans(text)))

    en, ko, ja = map(shape, names)
    assert ko == en
    assert ja == en


@pytest.mark.parametrize("name", _GUIDES + _READMES)
def test_the_first_version_with_the_command_is_stated(name: str) -> None:
    text = _text(name)
    assert "v0.1.623" in text[: text.index("dsql-migration-toolkit deploy --dsql")], name


@pytest.mark.parametrize("name", _GUIDES)
def test_an_ai_agent_is_told_to_run_the_dry_run_first(name: str) -> None:
    text = _text(name)
    assert "`deploy --dry-run`" in text, name
    # In place of a prompt that had the agent run the AWS CLI itself: the command checks who
    # owns its bucket on every call (tests/test_app_deploy.py).
    assert "```text" not in text, name


@pytest.mark.parametrize("ext,slot,cut", [
    ("", "replication slot", "If you deployed CDC"),
    (".ko", "복제 슬롯", "CDC를 배포했다면"),
    (".ja", "レプリケーションスロット", "CDC をデプロイした場合は"),
], ids=["en", "ko", "ja"])
def test_every_teardown_names_the_slot_of_a_full_load_without_cdc_infrastructure(
        ext: str, slot: str, cut: str) -> None:
    """The Full Load of a Full load + CDC run creates the slot; it holds WAL on the source."""
    guide = (_ROOT / f"deploy/DEPLOYMENT{ext}.md").read_text(encoding="utf-8")
    reference = (_ROOT / f"deploy/REFERENCE{ext}.md").read_text(encoding="utf-8")
    faq = (_ROOT / f"docs/manual/{ext[1:] or 'en'}/11-customer-faq.md").read_text(
        encoding="utf-8")
    fargate, host = guide.split("### Teardown\n")[1].split("### 5. Teardown\n")
    by_hand = reference[reference.index("cdc-stack"):]
    steps = {
        "Fargate guide": fargate.split("\n2. ")[0],
        "EC2 guide": host.split("```")[0],
        "reference": by_hand[by_hand.index("> 1. "):].split("\n> 2. ")[0],
        "FAQ": faq.split("**Q31.")[1].split("\n2. ")[0],
    }
    for name, step in steps.items():
        (line,) = [p for p in re.split(r"\n[> ]*\n", step)
                   if "PostgreSQL" in p and "Full load + CDC" in p] or [""]
        assert slot in line and "Start over" in line, name
    # The last check covers a source whose CDC infrastructure was never deployed.
    check = next(p for p in re.split(r"\n>\n", reference) if "list-secrets" in p)
    assert cut in check and slot not in check
