# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""What the deployment reference tells you to run by hand does what the text says.

The commands are pasted into bash and zsh against a stub ``aws``; the names, parameters and
permissions the text gives are read from the templates and the code.
"""

from __future__ import annotations

import re
import shutil
from pathlib import Path

import pytest
import yaml

from tests.test_s3_bucket_owner import _paste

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
