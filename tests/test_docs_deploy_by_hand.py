# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""What the deployment reference tells you to run by hand does what the text says.

The commands are pasted into bash and zsh against a stub ``aws``; the names, parameters and
permissions the text gives are read from the templates and the code.
"""

from __future__ import annotations

import re
import shutil
import textwrap
from pathlib import Path

import jmespath
import pytest
import yaml

from tests.test_s3_bucket_owner import _arg, _paste

_REPO = Path(__file__).resolve().parents[1]
_DEPLOY = _REPO / "deploy"
_SUFFIX = {"en": "", "ko": ".ko", "ja": ".ja"}
_LANGS = tuple(_SUFFIX)

needs_shells = pytest.mark.skipif(
    shutil.which("bash") is None or shutil.which("zsh") is None, reason="needs bash and zsh"
)


def _reference(lang: str) -> str:
    return (_DEPLOY / f"REFERENCE{_SUFFIX[lang]}.md").read_text(encoding="utf-8")


def _template(name: str) -> dict:
    return yaml.safe_load((_DEPLOY / name).read_text(encoding="utf-8"))


def _row(lang: str, parameter: str) -> str:
    """The single EC2 host's row for ``parameter``: the reference's last one of that name."""
    return re.findall(rf"^\| `{parameter}` \|.*$", _reference(lang), re.M)[-1]


# -- the EC2 host's egress to MSK ------------------------------------------------------------


@needs_shells
@pytest.mark.parametrize("shell", ["bash", "zsh"])
@pytest.mark.parametrize("lang", _LANGS)
def test_the_ec2_deploy_by_hand_leaves_the_hosts_egress_to_msk_at_its_default(
    lang: str, shell: str, tmp_path: Path
) -> None:
    # The block passed MskEgressCidr = the host's own subnet, but the MSK endpoints are in the
    # connector subnets (two or more, in different AZs), so Start CDC could not reach them.
    # The template's default lets the host reach any of them, as `deploy` does.
    (block,) = [
        b for b in re.findall(r"^```bash\n(.*?)^```$", _reference(lang), re.M | re.S)
        if "aws cloudformation deploy" in b and "cloudformation-ec2.yaml" in b
    ]
    (deploy,) = [
        c for c in _paste(tmp_path, block, owner_ok=True, shell=shell)
        if c[1:3] == ["cloudformation", "deploy"]
    ]
    overrides = deploy[deploy.index("--parameter-overrides") + 1:]
    template = _template("cloudformation-ec2.yaml")
    assert [o.partition("=")[0] for o in overrides] == [
        "VpcId", "HostSubnetId", "DsqlClusterArn", "SourceDbSecurityGroupId"
    ]
    assert template["Parameters"]["MskEgressCidr"]["Default"] == "0.0.0.0/0"
    assert "HOST_SUBNET_CIDR" not in _reference(lang)


@pytest.mark.parametrize("lang", _LANGS)
def test_the_ec2_guide_narrows_msk_egress_to_the_vpc_not_to_one_subnet(lang: str) -> None:
    vpc = _template("cdc-stack/cdc-stack.yaml")["Resources"]["MskCluster"]["Properties"][
        "VpcConfigs"
    ]
    assert "ConnectorSubnetIds" in str(vpc)  # a list: MSK is in every connector subnet
    row = _row(lang, "MskEgressCidr")
    assert "VPC" in row and "Start CDC" in row, lang
    ec2 = _template("cloudformation-ec2.yaml")
    label = ec2["Metadata"]["AWS::CloudFormation::Interface"]["ParameterLabels"]["MskEgressCidr"]
    description = " ".join(ec2["Parameters"]["MskEgressCidr"]["Description"].split())
    assert "connector subnet CIDR" not in label["default"] + description
    assert "VPC's CIDR" in label["default"]
    assert "every subnet of the CDC infrastructure" in description


# -- removing the CDC infrastructure without the app -----------------------------------------

_WITHOUT_THE_APP = {
    "en": "### Remove the CDC infrastructure without the app",
    "ko": "### 앱 없이 CDC 인프라 제거하기",
    "ja": "### アプリなしで CDC インフラを削除する",
}
_STACK = "dsql-cdc-stack"


def _without_the_app(lang: str) -> str:
    text = _reference(lang)
    start = text.index(f"\n{_WITHOUT_THE_APP[lang]}\n")
    return text[start : text.index("\n## ", start)]


def _blocks(section: str, language: str) -> list[str]:
    """The section's fenced blocks of ``language``, each a step's, without its indent."""
    found = re.findall(rf"^   ```{language}\n(.*?)^   ```$", section, re.M | re.S)
    return [textwrap.dedent(block) for block in found]


@needs_shells
@pytest.mark.parametrize("shell", ["bash", "zsh"])
@pytest.mark.parametrize("lang", _LANGS)
def test_the_cdc_teardown_without_the_app_reads_deletes_and_cleans_up(
    lang: str, shell: str, tmp_path: Path
) -> None:
    # The steps by hand were one delete-stack, though only the app drops the replication slot
    # and the publication and deletes the source secret: the slot kept WAL on the source.
    from dsql_migrator.core.secrets import cdc_source_secret_name

    section = _without_the_app(lang)
    calls = _paste(tmp_path, "\n".join(_blocks(section, "bash")), owner_ok=True, shell=shell)
    assert [tuple(c[1:4]) for c in calls] == [
        ("cloudformation", "describe-stacks", "--stack-name"),
        ("cloudformation", "delete-stack", "--stack-name"),
        ("cloudformation", "wait", "stack-delete-complete"),
        ("secretsmanager", "delete-secret", "--secret-id"),
    ]
    for call in calls[:3]:
        assert _arg(call, "--stack-name") == _STACK
    assert _arg(calls[3], "--secret-id") == cdc_source_secret_name(_STACK)
    # The secret goes last (its credentials drop the slot), after the SQL of step 3.
    assert section.index("DROP PUBLICATION") < section.index("delete-secret")

    # Step 1's query gives the names the later steps ask for, from the stack's parameters.
    parameters = _template("cdc-stack/cdc-stack.yaml")["Parameters"]
    stack = {"Parameters": [{"ParameterKey": k, "ParameterValue": f"<{k}>"} for k in parameters]}
    read = dict(jmespath.search(_arg(calls[0], "--query"), {"Stacks": [stack]}))
    assert set(read) == {
        "EngineType", "SourceDbHostname", "PgDatabaseName", "PgSlotName", "PgPublicationName",
        "SourceSecretName",
    }
    assert not any(parameters[name].get("NoEcho") for name in read)
    for name in ("PgDatabaseName", "PgSlotName", "PgPublicationName", "SourceSecretName"):
        assert f"`{name}`" in section, (lang, name)


@pytest.mark.parametrize("lang", _LANGS)
def test_the_cdc_teardown_sql_finds_and_drops_what_the_tool_created(lang: str) -> None:
    from dsql_migrator.core.cdc_pg_slot import pg_publication_name, pg_slot_name

    section = _without_the_app(lang)
    listing, drop = _blocks(section, "sql")
    slots, publications = (p.rstrip("%") for p in re.findall(r"LIKE '([^']+)'", listing))
    for stack in (_STACK, "mysql-dsql-cdc-stack", "dsql-cdc-" + "orders-" * 12):
        assert pg_slot_name(stack).startswith(slots)
        assert pg_publication_name(stack).startswith(publications)
    # The example names are the ones this stack name gives, up to their hash.
    assert f"`{pg_slot_name(_STACK)[:-8]}`" in section, lang
    assert f"`{pg_publication_name(_STACK)[:-8]}`" in section, lang
    # Both names are placeholders: nothing runs on the reader's source as pasted.
    assert re.fullmatch(
        r"SELECT pg_drop_replication_slot\('<[^>]+>'\);\n"
        r'DROP PUBLICATION IF EXISTS "<[^>]+>";\n', drop
    ), (lang, drop)


@pytest.mark.parametrize("lang", _LANGS)
def test_the_teardown_order_and_the_faq_lead_to_those_steps(lang: str) -> None:
    anchor = "#" + _WITHOUT_THE_APP[lang][4:].lower().replace(" ", "-")
    order = _reference(lang)[: _reference(lang).index(f"\n{_WITHOUT_THE_APP[lang]}\n")]
    assert order.count(f"({anchor})") == 2, lang  # step 1, and what to check at the end
    assert "mysql-dsql-migrator/cdc/" in order, lang
    faq = (_REPO / "docs" / "manual" / lang / "11-customer-faq.md").read_text(encoding="utf-8")
    assert f"REFERENCE{_SUFFIX[lang]}.md{anchor})" in faq, lang
    guide = (_DEPLOY / f"DEPLOYMENT{_SUFFIX[lang]}.md").read_text(encoding="utf-8")
    assert f"REFERENCE{_SUFFIX[lang]}.md{anchor})" in guide, lang
