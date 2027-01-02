# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Which job the app of an ECS Fargate stack is running, read from outside the app.

``deploy`` and ``destroy`` end the app's task, and with it a Full Load that runs in it. The app
saves its jobs in the tool's own S3 bucket (:class:`~dsql_migrator.core.job_store.S3JobStore`),
so they are looked up there before the operator is asked. The bucket is shared by every app of
the account and Region: the store names the app's stack with each job.
"""

from __future__ import annotations

import json
from datetime import datetime
from typing import Any, NamedTuple, Optional

from dsql_migrator.core.s3_ownership import OwnedBucket
from dsql_migrator.core.s3_provision import (
    earlier_plugin_bucket_name,
    regional_plugin_bucket_name,
)

#: The newest job objects that are looked at. Only those saved since the task started are, so
#: the limit is met by no real app.
_NEWEST = 100


class RunningJob(NamedTuple):
    text: str  # a sentence
    #: The job says that it is this app's. An app of v0.1.623 or earlier does not say it.
    known: bool
    full_load: bool


def running_job(
    s3: Any, account: str, region: str, *, stack: str, since: datetime
) -> Optional[RunningJob]:
    """The job that the app of ``stack`` is running, a Full Load before any other; ``None`` when
    there is none, or when the jobs cannot be read.

    ``since`` is when the app's task was created. A job that an earlier task left unfinished is
    still saved as running, and is older than that.
    """
    found: list[tuple[bool, bool, str]] = []
    try:
        for name in (
            regional_plugin_bucket_name(account, region),
            earlier_plugin_bucket_name(account, region),
        ):
            bucket = OwnedBucket(s3, name, account)
            try:
                rows = [
                    row for page in bucket.pages("jobs/") for row in page.get("Contents") or ()
                    if row["LastModified"] >= since
                ]
            except Exception:  # noqa: BLE001 - this account does not have a bucket of this name
                continue
            rows.sort(key=lambda row: row["LastModified"], reverse=True)
            for row in rows[:_NEWEST]:
                saved = bucket.head_key(row["Key"]).get("Metadata") or {}
                if saved.get("status") not in ("PENDING", "RUNNING"):
                    continue
                if saved.get("app", stack) != stack:
                    continue
                body = json.loads(bucket.get(row["Key"])["Body"].read())
                tables = _tables(json.loads(body["job"]))
                found.append(("app" in saved, bool(tables), tables or "A job is running."))
    except Exception:  # noqa: BLE001 - what is not known is not claimed
        return None
    if not found:
        return None
    known, full_load, text = max(found)
    return RunningJob(text, known, full_load)


def _tables(job: dict) -> str:
    """How far a Full Load is; ``""`` for any other job, whose steps are not tables."""
    chunks = [c for c in job.get("chunks") or () if "." in str(c.get("chunk_id"))]
    if not chunks:
        return ""
    done = sum(c.get("status") == "DONE" for c in chunks)
    return f"A Full Load is running: {done} of {len(chunks)} tables are done."


__all__ = ["RunningJob", "running_job"]
