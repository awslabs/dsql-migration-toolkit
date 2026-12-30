# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""The RDS API of one AWS account, for tests of the hosts that may get a password."""

from __future__ import annotations

import threading
from types import SimpleNamespace

from botocore.exceptions import ClientError


class FakeRds:
    """Has the DB instances and clusters given by their endpoints. ``session`` stands in for
    ``boto3.Session``; ``error`` is raised by every call.

    ``instances``: a host, or ``(host, engine)``. ``clusters``: ``(writer, reader, custom...)``,
    one cluster per page."""

    def __init__(self, *, instances=(), clusters=(), error=None) -> None:  # noqa: ANN001
        self._instances = [(i, "mysql") if isinstance(i, str) else i for i in instances]
        self._clusters = list(clusters)
        self.error = error
        self.clients: list = []  # (profile, region, config) of each client
        self.calls: list = []  # (operation, arguments) of each call
        self.threads: set = set()

    def session(self, profile_name=None):  # noqa: ANN001, ANN201
        def client(service, *, region_name=None, config=None):  # noqa: ANN001, ANN202
            assert service == "rds", f"a test reads {service} from a fake of RDS"
            self.clients.append((profile_name, region_name, config))
            return _Client(self, region_name)

        return SimpleNamespace(client=client)

    def _called(self, operation: str, arguments: dict) -> None:
        self.calls.append((operation, arguments))
        self.threads.add(threading.get_ident())
        if self.error is not None:
            raise self.error


class _Client:
    def __init__(self, account: FakeRds, region: str) -> None:
        self._account = account
        self._here = lambda host: f".{region}." in host

    def describe_db_instances(self, *, DBInstanceIdentifier: str) -> dict:  # noqa: N803
        self._account._called("DescribeDBInstances", {"id": DBInstanceIdentifier})
        found = [
            {
                "DBInstanceIdentifier": DBInstanceIdentifier,
                "Engine": engine,
                "Endpoint": {"Address": host, "Port": 3306, "HostedZoneId": "Z1"},
            }
            for host, engine in self._account._instances
            if host.split(".")[0] == DBInstanceIdentifier and self._here(host)
        ]
        if not found:
            raise client_error("DBInstanceNotFound", "DescribeDBInstances")
        return {"DBInstances": found}

    def describe_db_clusters(self, *, DBClusterIdentifier=None, Marker="0") -> dict:  # noqa: ANN001, N803
        self._account._called("DescribeDBClusters", {"id": DBClusterIdentifier})
        found = [
            {
                "DBClusterIdentifier": hosts[0].split(".")[0],
                "Engine": "aurora-mysql",
                "Endpoint": hosts[0],
                "ReaderEndpoint": hosts[1],
                "CustomEndpoints": list(hosts[2:]),
            }
            for hosts in self._account._clusters
            if self._here(hosts[0]) and DBClusterIdentifier in (None, hosts[0].split(".")[0])
        ]
        if DBClusterIdentifier is not None and not found:
            raise client_error("DBClusterNotFoundFault", "DescribeDBClusters")
        page = int(Marker)
        more = {"Marker": str(page + 1)} if page + 1 < len(found) else {}
        return {"DBClusters": found[page : page + 1], **more}

    def get_paginator(self, operation: str):  # noqa: ANN201
        def paginate():  # noqa: ANN202
            answer = getattr(self, operation)()
            yield answer
            while "Marker" in answer:
                answer = getattr(self, operation)(Marker=answer["Marker"])
                yield answer

        return SimpleNamespace(paginate=paginate)


def client_error(code: str, operation: str = "DescribeDBInstances", message: str = "no"):  # noqa: ANN201
    return ClientError({"Error": {"Code": code, "Message": message}}, operation)


def serve(monkeypatch, **account) -> FakeRds:  # noqa: ANN001, ANN003
    """Every boto3 session of the app reaches this account."""
    from dsql_migrator.core import aws_session

    rds = FakeRds(**account)
    monkeypatch.setattr(aws_session, "_default_session_factory", lambda: rds.session)
    return rds
