# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Which job an app runs, as ``deploy`` and ``destroy`` read it: what the app's own store saves
is what they find."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from typing import Any, Optional

import pytest
from botocore.exceptions import ClientError

from dsql_migrator.core.app_jobs import running_job
from dsql_migrator.core.job_store import S3JobStore
from dsql_migrator.core.models import ChunkState, MigrationJob
from dsql_migrator.core.s3_provision import (
    earlier_plugin_bucket_name,
    regional_plugin_bucket_name,
)

ME, REGION, APP = "111122223333", "eu-west-1", "dsql-migration-toolkit"
TASK_STARTED = datetime(2026, 1, 2, 3, tzinfo=timezone.utc)
NEW, EARLIER = regional_plugin_bucket_name(ME, REGION), earlier_plugin_bucket_name(ME, REGION)


class _Bucket:
    """One S3 bucket of this account; there is no other."""

    def __init__(self, name: str = NEW) -> None:
        self.name = name
        self.objects: dict[str, tuple[bytes, dict, datetime]] = {}
        self.now = TASK_STARTED + timedelta(minutes=5)
        self.reads: list[str] = []

    def _mine(self, bucket: str, owner: str) -> None:
        if bucket != self.name:
            raise ClientError({"Error": {"Code": "404"}, "ResponseMetadata": {
                "HTTPStatusCode": 404}}, "S3")
        assert owner == ME

    def head_bucket(self, Bucket: str, ExpectedBucketOwner: str) -> dict:  # noqa: N803
        self._mine(Bucket, ExpectedBucketOwner)
        return {}

    def put_object(  # noqa: N803
        self, Bucket: str, Key: str, Body: bytes, ExpectedBucketOwner: str, Metadata: dict, **_: Any
    ) -> dict:
        self._mine(Bucket, ExpectedBucketOwner)
        self.objects[Key] = (Body, Metadata, self.now)
        return {}

    def head_object(self, Bucket: str, Key: str, ExpectedBucketOwner: str) -> dict:  # noqa: N803
        self._mine(Bucket, ExpectedBucketOwner)
        self.reads.append(Key)
        return {"Metadata": self.objects[Key][1]}

    def get_object(self, Bucket: str, Key: str, ExpectedBucketOwner: str) -> dict:  # noqa: N803
        self._mine(Bucket, ExpectedBucketOwner)
        body = self.objects[Key][0]
        return {"Body": type("Body", (), {"read": lambda _self: body})()}

    def get_paginator(self, operation: str) -> Any:
        assert operation == "list_objects_v2"
        return self

    def paginate(self, Bucket: str, Prefix: str, ExpectedBucketOwner: str) -> Any:  # noqa: N803
        self._mine(Bucket, ExpectedBucketOwner)
        for key, (_, _, when) in self.objects.items():
            if key.startswith(Prefix):
                yield {"Contents": [{"Key": key, "LastModified": when}]}


class _Sts:
    def get_caller_identity(self) -> dict:
        return {"Account": ME}


def _save(
    bucket: _Bucket, job_id: str, status: str = "RUNNING", app: str = APP,
    chunks: tuple[str, ...] = ("DONE", "IN_PROGRESS", "PENDING"), named: str = "shop.t{}",
) -> None:
    job = MigrationJob(
        job_id=job_id, status=status,
        chunks=[ChunkState(chunk_id=named.format(i), status=s) for i, s in enumerate(chunks)],
    )
    S3JobStore(
        bucket.name, region=REGION, s3_client=bucket, sts_client=_Sts(), app_stack=app
    ).save(job, None)


def _look(bucket: _Bucket, since: datetime = TASK_STARTED) -> Optional[tuple]:
    return running_job(bucket, ME, REGION, stack=APP, since=since)


@pytest.mark.parametrize("name", [NEW, EARLIER])
def test_a_running_full_load_is_found_with_its_progress(name: str) -> None:
    bucket = _Bucket(name)
    _save(bucket, "done", "DONE")
    _save(bucket, "load")
    assert _look(bucket) == ("A Full Load is running: 1 of 3 tables are done.", True, True)


def test_what_another_app_or_an_earlier_task_left_is_not_this_apps() -> None:
    bucket = _Bucket()
    _save(bucket, "theirs", app="other-app")
    bucket.now = TASK_STARTED - timedelta(seconds=1)
    _save(bucket, "before")
    assert _look(bucket) is None
    assert bucket.reads == ["jobs/theirs.json"]  # the older ones are not even read


def test_an_app_that_does_not_name_itself_may_be_this_one() -> None:
    bucket = _Bucket()
    _save(bucket, "load", app="")
    found = _look(bucket)
    assert found is not None and found.known is False


def test_a_full_load_comes_before_another_job() -> None:
    bucket = _Bucket()
    _save(bucket, "load")
    _save(bucket, "cdc", chunks=("IN_PROGRESS",), named="create_stack")
    found = _look(bucket)
    assert found is not None and found.text.startswith("A Full Load is running")
    del bucket.objects["jobs/load.json"]
    assert _look(bucket) == ("A job is running.", True, False)


def test_what_cannot_be_read_is_not_claimed() -> None:
    class Denied(_Bucket):
        def head_object(self, **_: Any) -> dict:
            raise PermissionError("s3:GetObject")

    bucket = Denied()
    _save(bucket, "load")
    assert _look(bucket) is None
    assert running_job(_Bucket("none"), ME, REGION, stack=APP, since=TASK_STARTED) is None
