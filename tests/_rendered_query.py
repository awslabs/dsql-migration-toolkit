# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""How the Query Converter writes a PostgreSQL statement again.

A PostgreSQL statement with nothing to change is returned as the user wrote it. It is written
again only when something in the text changes: here an ABORT in front of it, which becomes
ROLLBACK.
"""

from __future__ import annotations

from dsql_migrator.core.models import SourceType
from dsql_migrator.core.query_converter import QueryConverter


def rendered(sql: str, *, pretty: bool = False) -> str:
    """The PostgreSQL ``sql`` as the converter writes it again."""
    result = QueryConverter(source_type=SourceType.POSTGRES).convert(f"ABORT; {sql}", pretty=pretty)
    assert result.converted_sql is not None and result.converted_sql.startswith("ROLLBACK; ")
    return result.converted_sql.removeprefix("ROLLBACK; ")
