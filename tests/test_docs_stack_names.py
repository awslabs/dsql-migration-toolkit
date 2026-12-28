# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""The deployment guide's app stack names and ``deploy/teardown.sh``'s missing-stack guard.

v0.1.590 renamed the distribution and its command to ``dsql-migration-toolkit``; the guide
still named a new app stack ``mysql-dsql-migrator`` (``mysql-dsql-migrator-ec2`` on a single
EC2 host). It now names them ``dsql-migration-toolkit`` and ``dsql-migration-toolkit-ec2``. A
stack created earlier keeps its name (CloudFormation cannot rename a stack), so the guide says
so before the update and teardown commands.

The rename makes a teardown with the wrong name likely, and CloudFormation's DeleteStack and
its ``stack-delete-complete`` waiter both succeed for a name no stack has (the waiter takes
the ValidationError of a missing stack as success): ``deploy/teardown.sh`` printed *Stack
deleted.* while the real stack kept running. It now needs the stack's name (no default),
reads the stack first, and deletes nothing when it does not exist -- except the ECR repository
with ``DELETE_ECR=true`` when CloudFormation lists a deleted stack of that name, so the
repository can still be removed after the stack is gone, but not for a wrong name of a stack
that still runs from it.

No AWS: the script runs against a stub ``aws`` that records its calls.
"""

from __future__ import annotations

import os
import re
import shutil
import subprocess
from pathlib import Path

import jmespath
import pytest

from dsql_migrator.core.cdc import CDC_STACK_NAME_LEGACY_PREFIX, CDC_STACK_NAME_PREFIX

from tests._deploy_docs import deploy_docs

_REPO = Path(__file__).resolve().parents[1]
_GUIDES = ("DEPLOYMENT.md", "DEPLOYMENT.ko.md", "DEPLOYMENT.ja.md")
_TEARDOWN = _REPO / "deploy" / "teardown.sh"

_APP, _EC2 = "dsql-migration-toolkit", "dsql-migration-toolkit-ec2"
_OLD_APP, _OLD_EC2 = "mysql-dsql-migrator", "mysql-dsql-migrator-ec2"
# The build stack (deploy/build_in_codebuild.sh's BUILD_STACK default) keeps its name.
_BUILD = "mysql-dsql-migrator-build"

# The keeps-its-name note, flattened, in each guide.
_NOTE = {
    "DEPLOYMENT.md": (
        "An app stack created from an earlier version of this guide is named "
        "`mysql-dsql-migrator` (`mysql-dsql-migrator-ec2` on a single EC2 host) and keeps "
        "that name: CloudFormation cannot rename a stack. Use your stack's name in the update "
        "and teardown commands."
    ),
    "DEPLOYMENT.ko.md": (
        "이 가이드의 이전 버전으로 만든 앱 스택의 이름은 `mysql-dsql-migrator`(단일 EC2 호스트는 "
        "`mysql-dsql-migrator-ec2`)이며 그대로 유지됩니다: CloudFormation은 스택 이름을 바꿀 수 "
        "없습니다. 업데이트와 정리(teardown) 명령에는 내 스택의 이름을 쓰세요."
    ),
    "DEPLOYMENT.ja.md": (
        "このガイドの以前のバージョンで作成したアプリスタックの名前は `mysql-dsql-migrator`(シングル "
        "EC2 ホストでは `mysql-dsql-migrator-ec2`)のままです: CloudFormation はスタック名を変更"
        "できません。 更新と解体のコマンドでは、ご自身のスタック名を使ってください。"
    ),
}
_CANNOT_RENAME = {
    "DEPLOYMENT.md": "CloudFormation cannot rename a stack",
    "DEPLOYMENT.ko.md": "스택 이름을 바꿀 수 없습니다",
    "DEPLOYMENT.ja.md": "スタック名を変更できません",
}

_FENCED_BASH = re.compile(r"^```bash\n(.*?)^```$", re.M | re.S)
_STACK_NAME_ARG = re.compile(r"(?:--stack-name[ =]+|\bCDC_STACK=)([^\s\\`\"]+)")
_TEARDOWN_ARG = re.compile(r"deploy/teardown\.sh(?:[ \t]+([^\s`]+))?")
# An old stack name as a whole name (not the ECR image, a bucket or a secret path).
_OLD_NAME = re.compile(r"(?<![-/\w])mysql-dsql-migrator(?:-ec2)?(?![-/:\w])", re.A)


def _guide(name: str) -> str:
    return deploy_docs(name)


def _flat(text: str) -> str:
    return " ".join(text.split())


def _section(text: str, heading: str) -> str:
    """From the line ``heading`` (a ``###`` heading) to the next ``##`` or ``###`` one."""
    start = text.index(f"\n{heading}\n")
    end = re.compile(r"^#{2,3} ", re.M).search(text, start + len(heading) + 2)
    return text[start:end.start() if end else len(text)]


@pytest.mark.parametrize("name", _GUIDES)
def test_the_guide_names_a_new_app_stack_dsql_migration_toolkit(name: str) -> None:
    # FAILS WITHOUT THE FIX: every deploy, describe, update and teardown command named the
    # stack mysql-dsql-migrator (mysql-dsql-migrator-ec2 on a single EC2 host).
    text = _guide(name)
    stacks = set(_STACK_NAME_ARG.findall(text))
    stacks |= {a for a in _TEARDOWN_ARG.findall(text) if a}
    app_stacks = {
        s for s in stacks
        if not s.startswith((CDC_STACK_NAME_PREFIX, CDC_STACK_NAME_LEGACY_PREFIX)) and s != _BUILD
    }
    assert app_stacks == {_APP, _EC2}, name
    # The build stack and the default cdc-stack keep theirs.
    assert {_BUILD, "dsql-cdc-stack"} <= stacks, name
    # The log group is /ecs/<stack name>-mysql-dsql-migrator (the template's suffix).
    assert f"aws logs tail /ecs/{_APP}-mysql-dsql-migrator " in text, name
    # The Console steps, the deploy command's defaults and the EC2 advice name the new stacks too:
    # past the keeps-its-name notes, no old stack name is left.
    rest = _flat(text).replace(_NOTE[name], "")
    assert _OLD_NAME.findall(rest) == [], name
    for new in (f"`{_APP}`", f"`{_EC2}`"):
        assert new in rest, (name, new)


@pytest.mark.parametrize("stack", [_APP, _EC2])
def test_the_new_stack_names_fit_the_templates_rules(stack: str) -> None:
    # The ALB is <stack>-alb, which ELBv2 caps at 32 characters, and Cognito login needs a
    # lower-case ALB DNS name: the guide's rule is lower case and 28 characters or fewer.
    assert stack == stack.lower()
    assert len(stack) <= 28 and len(f"{stack}-alb") <= 32
    # A name in the CDC deploy role's scope would put the app stack's own resources in it.
    assert not stack.startswith((CDC_STACK_NAME_PREFIX, CDC_STACK_NAME_LEGACY_PREFIX))


@pytest.mark.parametrize("name", _GUIDES)
def test_every_teardown_sh_call_names_its_stack(name: str) -> None:
    calls = [
        line for block in _FENCED_BASH.findall(_guide(name))
        for line in block.splitlines() if "deploy/teardown.sh" in line
    ]
    assert len(calls) == 2, name  # the stack only, and with DELETE_ECR=true
    for line in calls:
        (arg,) = _TEARDOWN_ARG.findall(line)
        assert arg == _APP, (name, line)
    assert any(line.startswith("DELETE_ECR=true ") for line in calls), name


_TEARDOWN_BY_HAND = {
    "DEPLOYMENT.md": "## Remove everything, by hand",
    "DEPLOYMENT.ko.md": "## 모두 직접 제거하기",
    "DEPLOYMENT.ja.md": "## すべてを手動で削除する",
}
_EC2_TEARDOWN = {
    "DEPLOYMENT.md": "### Teardown by hand",
    "DEPLOYMENT.ko.md": "### 직접 정리하기",
    "DEPLOYMENT.ja.md": "### 手動での削除",
}
_UPDATE = {
    "DEPLOYMENT.md": "### Update to a new image version",
    "DEPLOYMENT.ko.md": "### 새 이미지 버전으로 업데이트",
    "DEPLOYMENT.ja.md": "### 新しいイメージバージョンへの更新",
}

# What the guide says teardown.sh does for a name no stack in the Region has, flattened.
_TEARDOWN_MISSING = {
    "DEPLOYMENT.md": (
        "when no stack in the Region has that name it deletes nothing and says so. If the "
        "stack was already deleted, `DELETE_ECR=true` still removes the ECR repo:"
    ),
    "DEPLOYMENT.ko.md": (
        "리전에 그 이름의 스택이 없으면 아무것도 삭제하지 않고 그렇다고 알립니다. 스택을 이미 "
        "삭제했다면 `DELETE_ECR=true`로 ECR repo를 삭제할 수 있습니다:"
    ),
    "DEPLOYMENT.ja.md": (
        "リージョンにその名前のスタックがなければ 何も削除せずにそう表示します。スタックがすでに"
        "削除済みなら、`DELETE_ECR=true` を付ければ ECR リポジトリを削除できます:"
    ),
}


@pytest.mark.parametrize("name", _GUIDES)
def test_the_guide_says_teardown_keeps_the_repo_for_a_name_no_stack_had(name: str) -> None:
    # FAILS WITHOUT THE FIX: the guide said DELETE_ECR=true removed the ECR repo for any name
    # no stack had -- a wrong name for a stack still running from it included.
    teardown = _flat(_section(_guide(name), _TEARDOWN_BY_HAND[name]))
    assert _TEARDOWN_MISSING[name] in teardown, name


@pytest.mark.parametrize("name", _GUIDES)
def test_the_guide_says_an_earlier_stack_keeps_its_name(name: str) -> None:
    # FAILS WITHOUT THE FIX: nothing told the operator of an earlier deployment that its stack
    # keeps the old name, which the guide's commands no longer use.
    text = _guide(name)
    flat = _flat(text)
    assert _CANNOT_RENAME[name] in _NOTE[name] and f"`{_OLD_APP}`" in _NOTE[name]
    assert f"`{_OLD_EC2}`" in _NOTE[name]
    # Under the stack-name rule (by hand) and in the guide's update section.
    assert flat.count(_NOTE[name]) == 2, name
    rule = re.search(r"`<[^>`]+>-alb`", text)
    assert rule is not None, name
    after_rule = text[rule.end():text.index("export TEMPLATE_BUCKET=", rule.end())]
    assert _NOTE[name] in _flat(after_rule), name
    assert _NOTE[name] in _flat(_section(text, _UPDATE[name])), name


@pytest.mark.parametrize("name", _GUIDES)
def test_the_leftover_check_finds_every_stack_the_guide_creates(name: str) -> None:
    # FAILS WITHOUT THE FIX: the "verify nothing is left" query listed stacks starting with
    # mysql-dsql or dsql-cdc-, so a dsql-migration-toolkit stack the guide now creates was
    # never reported as left behind.
    text = _guide(name)
    # (The query's JMESPath literals are \`-escaped inside the code span.)
    (query,) = re.findall(r"`([^`\n]*list-stacks[^`\n]*)`", text.replace("\\`", "\x00"))
    prefixes = re.findall(r"starts_with\(StackName,\x00([^\x00]+)\x00\)", query)
    assert prefixes, name
    for stack in (_APP, _EC2, _OLD_APP, _OLD_EC2, _BUILD, "dsql-cdc-stack", "mysql-dsql-cdc-stack"):
        assert stack.startswith(tuple(prefixes)), (name, stack)
    flat = _flat(text)
    assert "`dsql-migration-toolkit*`" in flat, name


# ---------------------------------------------------------------------------
# deploy/teardown.sh against a stub aws
# ---------------------------------------------------------------------------

_REGION = "us-east-1"
_DENIED = (
    "An error occurred (AccessDenied) when calling the DescribeStacks operation: "
    "User is not authorized to perform: cloudformation:DescribeStacks"
)
_LIST_DENIED = (
    "An error occurred (AccessDenied) when calling the ListStacks operation: "
    "User is not authorized to perform: cloudformation:ListStacks"
)
# The stub records each call (tab-separated arguments) and answers describe-stacks as
# STUB_STACK says: the stack exists, does not exist (the CLI's ValidationError, exit 254), or
# the call is refused. It answers list-stacks with STUB_DELETED, the JSON the script's query
# returns (the deleted stack's name as a JSON string, or null when none is listed), or
# refuses it when STUB_DELETED is "denied". Every other call succeeds -- as
# CloudFormation's delete and waiter do for a missing stack.
_STUB_AWS = r"""#!/bin/sh
{ printf 'aws'; for a in "$@"; do printf '\t%s' "$a"; done; printf '\n'; } >> "$STUB_LOG"
if [ "$1" = cloudformation ] && [ "$2" = describe-stacks ]; then
  case "$STUB_STACK" in
    present) echo "$4"; exit 0 ;;
    missing) echo "An error occurred (ValidationError) when calling the DescribeStacks operation: Stack with id $4 does not exist" >&2; exit 254 ;;
    denied) echo "An error occurred (AccessDenied) when calling the DescribeStacks operation: User is not authorized to perform: cloudformation:DescribeStacks" >&2; exit 254 ;;
  esac
fi
if [ "$1" = cloudformation ] && [ "$2" = list-stacks ]; then
  case "$STUB_DELETED" in
    denied) echo "An error occurred (AccessDenied) when calling the ListStacks operation: User is not authorized to perform: cloudformation:ListStacks" >&2; exit 254 ;;
    *) echo "$STUB_DELETED"; exit 0 ;;
  esac
fi
exit 0
"""


def _teardown(
    tmp_path: Path, *args: str, stack: str = "present", deleted: str = "null", **env: str
) -> tuple[subprocess.CompletedProcess[str], list[list[str]]]:
    bash = shutil.which("bash")
    assert bash is not None
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir(exist_ok=True)
    (bin_dir / "aws").write_text(_STUB_AWS)
    (bin_dir / "aws").chmod(0o755)
    log = tmp_path / "calls.log"
    log.write_text("")
    base = {
        "PATH": f"{bin_dir}{os.pathsep}/usr/bin{os.pathsep}/bin", "HOME": str(tmp_path),
        "STUB_LOG": str(log), "STUB_STACK": stack, "STUB_DELETED": deleted,
        "AWS_REGION": _REGION,
    }
    base.update(env)
    run = subprocess.run(
        [bash, str(_TEARDOWN), *args], env={k: v for k, v in base.items() if v is not None},
        cwd=tmp_path, capture_output=True, text=True, timeout=60, check=False,
    )
    return run, [line.split("\t")[1:] for line in log.read_text().splitlines()]


def _ops(calls: list[list[str]]) -> list[tuple[str, str]]:
    return [(c[0], c[1]) for c in calls]


_DESCRIBE, _DELETE, _WAIT, _LIST = (
    ("cloudformation", "describe-stacks"),
    ("cloudformation", "delete-stack"),
    ("cloudformation", "wait"),
    ("cloudformation", "list-stacks"),
)
_ECR_DELETE = ("ecr", "delete-repository")

needs_bash = pytest.mark.skipif(shutil.which("bash") is None, reason="needs bash")


@needs_bash
def test_teardown_deletes_nothing_when_the_stack_does_not_exist(tmp_path: Path) -> None:
    # FAILS WITHOUT THE FIX: the script called delete-stack and its waiter for a name no
    # stack has, both succeeded, and it printed "Stack deleted." with exit 0.
    run, calls = _teardown(tmp_path, "gone", stack="missing")
    assert run.returncode != 0
    assert _ops(calls) == [_DESCRIBE]
    assert f"stack gone not found in {_REGION}: nothing deleted" in run.stderr
    assert _OLD_APP in run.stderr  # the next step: the earlier name
    assert "Stack deleted." not in run.stdout


def _arg(call: list[str], flag: str) -> str:
    return call[call.index(flag) + 1]


@needs_bash
def test_teardown_still_deletes_the_ecr_repo_when_the_stack_is_gone(tmp_path: Path) -> None:
    # FAILS WITHOUT THE FIX: the stack was "deleted" again. With the guard alone, the repo
    # could no longer be removed once the stack was gone.
    run, calls = _teardown(
        tmp_path, "gone", stack="missing", deleted='"gone"', DELETE_ECR="true"
    )
    assert run.returncode == 0, run.stderr
    assert _ops(calls) == [_DESCRIBE, _LIST, _ECR_DELETE]
    assert _arg(calls[2], "--repository-name") == "mysql-dsql-migrator"
    assert f"Stack gone in {_REGION} was already deleted: no stack deleted." in run.stdout


@needs_bash
def test_teardown_asks_cloudformation_for_a_deleted_stack_of_exactly_that_name(
    tmp_path: Path,
) -> None:
    # The script's list-stacks call, read as the CLI runs it: the deleted stacks of the
    # Region, the whole listing (JSON output applies --query after every page is fetched;
    # text output would apply it page by page), matched by exact name.
    _, calls = _teardown(
        tmp_path, "gone", stack="missing", deleted='"gone"', DELETE_ECR="true"
    )
    (listing,) = [c for c in calls if (c[0], c[1]) == _LIST]
    assert _arg(listing, "--stack-status-filter") == "DELETE_COMPLETE"
    assert _arg(listing, "--region") == _REGION
    assert _arg(listing, "--output") == "json"
    query = _arg(listing, "--query")

    def deleted(*names: str) -> object:
        summaries = [{"StackName": n, "StackStatus": "DELETE_COMPLETE"} for n in names]
        return jmespath.search(query, {"StackSummaries": summaries})

    assert deleted("gone") == "gone"
    assert deleted("other", "gone", "gone") == "gone"  # deleted twice
    assert deleted() is None
    assert deleted("gone-2", "Gone", "ungone", _APP) is None
    assert jmespath.search(query, {}) is None  # no listing at all: no error either


@needs_bash
def test_teardown_keeps_the_ecr_repo_for_a_name_no_stack_had(tmp_path: Path) -> None:
    # FAILS WITHOUT THE FIX: a wrong name -- an earlier deployment's stack is
    # mysql-dsql-migrator, while the guide's teardown now names dsql-migration-toolkit --
    # with DELETE_ECR=true deleted the ECR repository the still-running stack pulls its image
    # from, and exited 0 after a routine-looking progress line.
    run, calls = _teardown(tmp_path, _APP, stack="missing", deleted="null", DELETE_ECR="true")
    assert run.returncode == 1
    assert _ops(calls) == [_DESCRIBE, _LIST]
    assert (
        f"stack {_APP} not found in {_REGION}, and no stack of that name was deleted there "
        "in the last 90 days: nothing deleted, the ECR repository included."
    ) in _flat(run.stderr)
    assert _OLD_APP in run.stderr  # the next step: the earlier name
    assert "Deleting ECR repository" not in run.stdout


@needs_bash
def test_teardown_keeps_the_ecr_repo_when_it_cannot_list_deleted_stacks(tmp_path: Path) -> None:
    run, calls = _teardown(
        tmp_path, "gone", stack="missing", deleted="denied", DELETE_ECR="true"
    )
    assert run.returncode == 1
    assert _ops(calls) == [_DESCRIBE, _LIST]
    assert _LIST_DENIED in run.stderr
    assert (
        f"could not check whether stack gone was deleted in {_REGION}: nothing deleted, the "
        "ECR repository included."
    ) in _flat(run.stderr)


@needs_bash
@pytest.mark.parametrize("delete_ecr", ["false", "true"])
def test_teardown_needs_a_stack_name(tmp_path: Path, delete_ecr: str) -> None:
    # FAILS WITHOUT THE FIX: with no argument the script deleted mysql-dsql-migrator, which
    # is an older, possibly live, deployment now that the guide names new stacks
    # dsql-migration-toolkit.
    run, calls = _teardown(tmp_path, AWS_REGION=None, DELETE_ECR=delete_ecr)
    assert run.returncode == 2
    assert calls == []  # not even `aws configure get region`
    assert "usage: AWS_REGION=<region> deploy/teardown.sh <stack-name>" in run.stderr
    assert _OLD_APP in run.stderr


@needs_bash
def test_teardown_deletes_an_existing_stack(tmp_path: Path) -> None:
    run, calls = _teardown(tmp_path, _APP)
    assert run.returncode == 0, run.stderr
    assert _ops(calls) == [_DESCRIBE, _DELETE, _WAIT]
    for call in calls:
        assert call[call.index("--stack-name") + 1] == _APP
        assert call[call.index("--region") + 1] == _REGION
    assert calls[2][2] == "stack-delete-complete"
    assert "Stack deleted." in run.stdout and "Keeping ECR repository" in run.stdout


@needs_bash
def test_teardown_takes_the_stack_name_from_the_environment(tmp_path: Path) -> None:
    run, calls = _teardown(tmp_path, STACK_NAME=_OLD_APP, DELETE_ECR="true")
    assert run.returncode == 0, run.stderr
    assert _ops(calls) == [_DESCRIBE, _DELETE, _WAIT, _ECR_DELETE]
    assert calls[1][calls[1].index("--stack-name") + 1] == _OLD_APP


@needs_bash
@pytest.mark.parametrize("delete_ecr", ["false", "true"])
def test_teardown_stops_when_it_cannot_read_the_stack(tmp_path: Path, delete_ecr: str) -> None:
    # Any other describe-stacks failure (credentials, permissions) is not "no such stack":
    # AWS's own message is shown and nothing is deleted, the ECR repository included.
    run, calls = _teardown(tmp_path, _APP, stack="denied", DELETE_ECR=delete_ecr)
    assert run.returncode == 1
    assert _ops(calls) == [_DESCRIBE]
    assert _DENIED in run.stderr
    assert f"could not read stack {_APP} in {_REGION}: nothing deleted" in run.stderr


# ---------------------------------------------------------------------------
# The single EC2 host's teardown block (6. Teardown), against the same stub aws
# ---------------------------------------------------------------------------


def _ec2_teardown_block(name: str) -> str:
    """The guide's fenced bash block that deletes the EC2 host stack."""
    (block,) = [
        block for block in _FENCED_BASH.findall(_section(_guide(name), _EC2_TEARDOWN[name]))
        if "stack-delete-complete" in block
    ]
    return block


def _run_block(tmp_path: Path, block: str, *, stack: str) -> tuple[int, list[list[str]]]:
    bash = shutil.which("bash")
    assert bash is not None
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir(exist_ok=True)
    (bin_dir / "aws").write_text(_STUB_AWS)
    (bin_dir / "aws").chmod(0o755)
    log = tmp_path / "calls.log"
    log.write_text("")
    env = {
        "PATH": f"{bin_dir}{os.pathsep}/usr/bin{os.pathsep}/bin", "HOME": str(tmp_path),
        "STUB_LOG": str(log), "STUB_STACK": stack, "STUB_DELETED": "null", "AWS_REGION": _REGION,
    }
    run = subprocess.run(
        [bash, "-c", block], env=env, cwd=tmp_path, capture_output=True, text=True, timeout=60,
        check=False,
    )
    return run.returncode, [line.split("\t")[1:] for line in log.read_text().splitlines()]


@needs_bash
@pytest.mark.parametrize("name", _GUIDES)
def test_the_ec2_teardown_deletes_nothing_for_a_name_no_stack_has(
    tmp_path: Path, name: str
) -> None:
    # FAILS WITHOUT THE FIX: the block ran delete-stack and its waiter for a name no stack has
    # -- an EC2 host stack from an earlier guide is mysql-dsql-migrator-ec2 -- both exited 0,
    # and the host kept running (final review, finding 5).
    block = _ec2_teardown_block(name)
    code, calls = _run_block(tmp_path, block, stack="missing")
    assert code != 0, name
    assert _ops(calls) == [_DESCRIBE], name
    assert _arg(calls[0], "--stack-name") == _EC2
    # A stack of that name is deleted, then waited for.
    code, calls = _run_block(tmp_path, block, stack="present")
    assert code == 0, name
    assert _ops(calls) == [_DESCRIBE, _DELETE, _WAIT], name
    assert {_arg(call, "--stack-name") for call in calls} == {_EC2}
