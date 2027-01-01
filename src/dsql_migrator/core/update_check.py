# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Whether a newer version of the tool is published, read once a day for the sidebar.

The read is anonymous and says nothing about this deployment. Its answer comes from another
host, so nothing of it is used but three numbers.
"""

from __future__ import annotations

import json
import logging
import re
import threading
import time
import urllib.request
from typing import Optional
from urllib.parse import urlsplit

_HOST = "api.github.com"
_LATEST_RELEASE_URL = f"https://{_HOST}/repos/awslabs/dsql-migration-toolkit/releases/latest"
CHANGELOG_URL = "https://github.com/awslabs/dsql-migration-toolkit/blob/main/CHANGELOG.md"

_TIMEOUT_SECONDS = 5.0
# The answer holds the release notes too; they are a few KB.
_MAX_BYTES = 1_000_000
_DAY_SECONDS = 24 * 60 * 60.0
_RETRY_SECONDS = 60 * 60.0

_VERSION = re.compile(r"([0-9]{1,6})\.([0-9]{1,6})\.([0-9]{1,6})")

_log = logging.getLogger(__name__)

# The last published version that was read; one for the process, whatever its pages.
_latest: Optional[tuple[int, int, int]] = None
_started = False


def parse_version(text: object) -> Optional[tuple[int, int, int]]:
    """``X.Y.Z`` as numbers; ``None`` for anything else."""
    match = _VERSION.fullmatch(text) if isinstance(text, str) else None
    return (int(match[1]), int(match[2]), int(match[3])) if match else None


def newer_version(running: str) -> Optional[str]:
    """The published version when it is newer than ``running``. Reads nothing."""
    latest, own = _latest, parse_version(running)
    if latest is None or own is None or latest <= own:
        return None
    return ".".join(str(number) for number in latest)


class _SameHostRedirects(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):  # noqa: D102
        target = urlsplit(newurl)
        if target.scheme != "https" or target.netloc != _HOST:
            return None  # the redirect itself is then the (failed) answer
        return super().redirect_request(req, fp, code, msg, headers, newurl)


def _open(request: urllib.request.Request):
    return urllib.request.build_opener(_SameHostRedirects).open(
        request, timeout=_TIMEOUT_SECONDS
    )


def read_latest_release() -> bool:
    """Read the latest release once; ``False`` when that did not give a version."""
    global _latest
    request = urllib.request.Request(
        _LATEST_RELEASE_URL,
        headers={
            "User-Agent": "dsql-migration-toolkit",
            "Accept": "application/vnd.github+json",
        },
    )
    try:
        with _open(request) as response:
            body = response.read(_MAX_BYTES + 1)
        if len(body) > _MAX_BYTES:
            raise ValueError("the answer is too long")
        tag = json.loads(body)["tag_name"]
        version = parse_version(tag[1:]) if tag.startswith("v") else None
    except Exception as exc:  # noqa: BLE001 - a network without internet access is normal
        _log.debug("The latest release could not be read: %s", type(exc).__name__)
        return False
    if version is None:
        return False
    _latest = version
    return True


def _read_every_day() -> None:
    while True:
        time.sleep(_DAY_SECONDS if read_latest_release() else _RETRY_SECONDS)


def start_update_check() -> None:
    """Start the daily read on a thread of its own, once per process."""
    global _started
    if _started:
        return
    _started = True
    threading.Thread(target=_read_every_day, name="update-check", daemon=True).start()
