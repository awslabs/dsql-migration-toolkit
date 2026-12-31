# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""The package's source must compile on Python 3.10, the oldest version pyproject.toml allows.

The suite runs on a newer Python, so it does not notice syntax that 3.10 and 3.11 refuse. The
one that slips in is inside an f-string: only Python 3.12 and later take the f-string's own
quote, a backslash or a comment between its braces.
"""

from __future__ import annotations

import ast
import io
import tokenize
from pathlib import Path

import pytest

_SRC = Path(__file__).resolve().parent.parent / "src"
_FSTRING_START = getattr(tokenize, "FSTRING_START", None)  # Python 3.12+


def _newer_fstring_lines(source: str) -> "list[int]":
    """The lines with an f-string that Python 3.10 and 3.11 cannot read."""
    lines: list[int] = []
    quotes: list[str] = []  # the closing quotes of the f-strings around the token
    for token in tokenize.generate_tokens(io.StringIO(source).readline):
        if token.type == tokenize.FSTRING_END:
            quotes.pop()
            continue
        text_of_the_outer = token.type == tokenize.FSTRING_MIDDLE and len(quotes) == 1
        if quotes and not text_of_the_outer and (
            token.type == tokenize.COMMENT
            or "\\" in token.string
            or any(quote in token.string for quote in quotes)
        ):
            lines.append(token.start[0])
        if token.type == _FSTRING_START:
            quotes.append(token.string.lstrip("rRfF"))
    return lines


@pytest.mark.skipif(_FSTRING_START is None, reason="Python 3.10 and 3.11 compile it themselves")
@pytest.mark.parametrize(("source", "lines"), [
    ('x = f"{a} {b!r:>{w}}"\n', []),
    ('x = f"{d[\'k\']} \\" \\n {{}}"\n', []),
    ('x = f"""{d["k"]} "q" {f\'{a}\'}"""\n', []),
    ('x = f"{d["k"]}"\n', [1]),
    ('x = f"{", ".join(a)}"\n', [1]),
    ('x = f"({g([f"\'{r}\'" for r in a])})"\n', [1]),
    ('x = f"{\'\\n\'.join(a)}"\n', [1]),
])
def test_the_check_finds_what_older_pythons_refuse(source: str, lines: "list[int]") -> None:
    compile(source, "x", "exec")
    assert sorted(set(_newer_fstring_lines(source))) == lines


def test_every_source_file_compiles_on_the_oldest_supported_python() -> None:
    files = sorted(_SRC.rglob("*.py"))
    assert len(files) > 100
    for path in files:
        source = path.read_text(encoding="utf-8")
        ast.parse(source, str(path), feature_version=(3, 10))
        if _FSTRING_START is not None:
            assert not _newer_fstring_lines(source), path
