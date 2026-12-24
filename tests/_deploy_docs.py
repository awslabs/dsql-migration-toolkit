# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""The deployment guide and its reference, read as one text.

deploy/DEPLOYMENT.md says how to deploy with the command; deploy/REFERENCE.md holds the
parameters, the steps by hand and the security notes. A fact pinned by a test may be on either.
"""

from __future__ import annotations

from pathlib import Path

_DEPLOY = Path(__file__).resolve().parents[1] / "deploy"


def deploy_docs(name: str) -> str:
    """The guide named (``DEPLOYMENT.ko.md``) followed by the reference in its language."""
    names = (name, name.replace("DEPLOYMENT", "REFERENCE"))
    return "\n\n".join((_DEPLOY / n).read_text(encoding="utf-8") for n in names)
