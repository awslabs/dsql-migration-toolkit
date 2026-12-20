# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""v0.1.595 D5: bold and italic that end right before a Korean or Japanese particle.

Under CommonMark (GitHub, GitLab), a closing ``**`` or ``*`` that comes right after
punctuation (a backtick, ``)``, ``）``, ``…``, ``"``, ``?``) and right before a letter (a
Hangul or kana particle such as 를 or を) is not right-flanking, so it does not close: the
reader sees the asterisks and no bold. The particle goes inside instead: ``**`x`를**``, not
``**`x`**를``.

The checker finds emphasis delimiters the way CommonMark 0.31 does ("left-flanking" and
"right-flanking" delimiter runs; punctuation is Unicode P* or S*; the start and end of a line
count as whitespace). Fenced code and HTML blocks are skipped. An HTML block starts the way
CommonMark starts one (a comment, a block tag such as ``<details>`` or ``<div>``, or a line
that is one whole tag such as ``<br>``) and runs to its end; a line that starts with an
autolink (``<https://…>``) or inline HTML (``<kbd>``) is text. A paragraph, list item, heading
or table cell is one unit. Code-span contents are masked, keeping the backticks. The ``**`` runs of a
unit pair in order: each opener must be left-flanking and have a closer, and each closer must
be right-flanking. Single ``*`` runs pair the same way, except that a ``*`` between brackets
(``COUNT(*)``) is a literal asterisk, flagged only when it falls inside an italic (CommonMark
closes the italic there), and a unit left with one single ``*`` is a literal mark (the
deployment guides' ``no*``).

Scope: the manual in all three languages, the READMEs, the deployment guides and the scripts
READMEs, plus the CHANGELOG.ko/.ja sections from v0.1.595 on. Older changelog entries are
history and are left as they were. (docs/dev/ is git-ignored, so it is not read.)
"""

from __future__ import annotations

import re
import unicodedata

import pytest

from tests.test_g25_docs import ROOT

_DOCS = (
    "docs/manual/*/*.md",
    "README*.md",
    "deploy/*.md",
    "deploy/cdc-stack/README.md",
    "scripts/README*.md",
)
_CHANGELOGS = ("CHANGELOG.ko.md", "CHANGELOG.ja.md")
_FIRST_CHECKED_RELEASE = (0, 1, 595)

_FENCE = re.compile(r"^\s*(`{3,}|~{3,})")
_QUOTE = re.compile(r"^\s{0,3}>\s?")
_LIST_ITEM = re.compile(r"^\s*(?:[-+*]|\d{1,9}[.)])(?:\s+|$)")
_HEADING_OR_BREAK = re.compile(r"^\s{0,3}(?:#{1,6}(?:\s|$)|(?:-{3,}|={3,}|\*{3,})\s*$)")
_RELEASE_HEADING = re.compile(r"^## v(\d+)\.(\d+)\.(\d+)\b")

# CommonMark 0.31 HTML blocks (spec section 4.6). Types 1-5 end at a marker, 6-7 at a blank line.
_HTML_RAW = re.compile(r"<(pre|script|style|textarea)(?:[ \t>]|$)", re.IGNORECASE)
_HTML_MARKED = (("<!--", "-->"), ("<?", "?>"), ("<![CDATA[", "]]>"))
_HTML_DECLARATION = re.compile(r"<![A-Za-z]")
_HTML_BLOCK_TAG = re.compile(r"</?([A-Za-z][A-Za-z0-9]*)(?:[ \t]|/?>|$)")
_HTML_BLOCK_TAGS = frozenset({
    "address", "article", "aside", "base", "basefont", "blockquote", "body", "caption", "center",
    "col", "colgroup", "dd", "details", "dialog", "dir", "div", "dl", "dt", "fieldset",
    "figcaption", "figure", "footer", "form", "frame", "frameset", "h1", "h2", "h3", "h4", "h5",
    "h6", "head", "header", "hr", "html", "iframe", "legend", "li", "link", "main", "menu",
    "menuitem", "nav", "noframes", "ol", "optgroup", "option", "p", "param", "search", "section",
    "summary", "table", "tbody", "td", "tfoot", "th", "thead", "title", "tr", "track", "ul",
})
_ATTRIBUTE = (
    r"""[ \t]+[A-Za-z_:][A-Za-z0-9_.:-]*"""
    r"""(?:[ \t]*=[ \t]*(?:[^ \t"'=<>`]+|'[^']*'|"[^"]*"))?"""
)
_HTML_TAG_LINE = re.compile(
    rf"(?:<[A-Za-z][A-Za-z0-9-]*(?:{_ATTRIBUTE})*[ \t]*/?>|</[A-Za-z][A-Za-z0-9-]*[ \t]*>)[ \t]*$"
)


def _space(ch: str) -> bool:
    return ch == "" or ch in "\t\n\f\r" or unicodedata.category(ch) == "Zs"


def _punct(ch: str) -> bool:
    return ch != "" and unicodedata.category(ch)[0] in "PS"


def _left_flanking(before: str, after: str) -> bool:
    return not _space(after) and (not _punct(after) or _space(before) or _punct(before))


def _right_flanking(before: str, after: str) -> bool:
    return not _space(before) and (not _punct(before) or _space(after) or _punct(after))


def _fence_opener(line: str) -> str | None:
    m = _FENCE.match(line)
    if not m:
        return None
    if m.group(1)[0] == "`" and "`" in line[m.end():]:
        return None  # ```x``` on one line is a code span, not a fence
    return m.group(1)


def _html_block_end(line: str, in_paragraph: bool) -> str | None:
    """How the HTML block that ``line`` (stripped) starts ends: a marker such as ``-->``, or
    "" for the next blank line. None when the line starts no HTML block: an autolink
    (``<https://…>``) or a line that opens with inline HTML (``<kbd>C</kbd> …``) is text, and a
    line that is one whole tag continues a paragraph instead of starting a block."""
    raw = _HTML_RAW.match(line)
    if raw:
        return f"</{raw.group(1).lower()}>"
    for opener, end in _HTML_MARKED:
        if line.startswith(opener):
            return end
    if _HTML_DECLARATION.match(line):
        return ">"
    tag = _HTML_BLOCK_TAG.match(line)
    if tag and tag.group(1).lower() in _HTML_BLOCK_TAGS:
        return ""
    if not in_paragraph and _HTML_TAG_LINE.match(line):
        return ""
    return None


def _units(text: str) -> list[tuple[int, str]]:
    """(line number of its first line, text) for each inline unit outside fenced code and
    HTML blocks."""
    units: list[tuple[int, str]] = []
    buf: list[str] = []
    start = 0
    fence: str | None = None
    html: str | None = None  # the end of the HTML block being skipped ("" = a blank line)

    def flush() -> None:
        if buf:
            units.append((start, "\n".join(buf)))
            buf.clear()

    for no, line in enumerate(text.split("\n"), 1):
        if fence:
            m = _FENCE.match(line)
            if (m and m.group(1)[0] == fence[0] and len(m.group(1)) >= len(fence)
                    and not line[m.end():].strip()):
                fence = None
            continue
        quoted = line
        while _QUOTE.match(line):
            line = _QUOTE.sub("", line, count=1)
        stripped = line.strip()
        if html is not None:
            if (html in stripped.lower()) if html else not stripped:
                html = None
            continue
        opener = _fence_opener(quoted)
        if opener:
            flush()
            fence = opener
            continue
        if not stripped:
            flush()
            continue
        end = _html_block_end(stripped, bool(buf))
        if end is not None:
            flush()
            if not end or end not in stripped.lower():
                html = end
            continue
        if stripped.startswith("|"):
            flush()
            units.extend(
                (no, cell.strip()) for cell in re.split(r"(?<!\\)\|", stripped) if cell.strip()
            )
            continue
        if _HEADING_OR_BREAK.match(line):
            flush()
            units.append((no, stripped))
            continue
        if _LIST_ITEM.match(line):
            flush()
            stripped = _LIST_ITEM.sub("", line, count=1).strip()
        if not buf:
            start = no
        buf.append(stripped)
    flush()
    return units


def _mask_code(text: str) -> str:
    """The text with code-span contents replaced by letters (backticks kept)."""
    out: list[str] = []
    i, n = 0, len(text)
    while i < n:
        ch = text[i]
        if ch == "\\" and i + 1 < n and ord(text[i + 1]) < 128 and _punct(text[i + 1]):
            out.append("\\!")  # an escaped character is literal punctuation
            i += 2
            continue
        if ch != "`":
            out.append(ch)
            i += 1
            continue
        j = i
        while j < n and text[j] == "`":
            j += 1
        run, k, close = j - i, j, -1
        while k < n:
            if text[k] != "`":
                k += 1
                continue
            e = k
            while e < n and text[e] == "`":
                e += 1
            if e - k == run:
                close = k
                break
            k = e
        if close < 0:
            out.append(text[i:j])
            i = j
            continue
        out.append("`" * run + re.sub(r"[^\n]", "x", text[j:close]) + "`" * run)
        i = close + run
    return "".join(out)


def _bracketed(before: str, after: str) -> bool:
    """``(*)``: a single ``*`` between an opening and a closing bracket."""
    return bool(before and after) and (
        unicodedata.category(before) == "Ps" and unicodedata.category(after) == "Pe"
    )


def _unclosed(unit: str) -> list[int]:
    """Positions of the ``**`` / ``*`` runs that cannot open or close as written."""
    masked = _mask_code(unit)
    bad: list[int] = []
    for length in (2, 1):
        runs = [
            (m.start(), masked[m.start() - 1] if m.start() else "", masked[m.end():m.end() + 1])
            for m in re.finditer(r"\*+", masked)
            if len(m.group()) == length
        ]
        literal: list[int] = []
        if length == 1:
            # COUNT(*) is a literal asterisk, but CommonMark lets it close an italic open
            # before it, so it is checked only against the pairs below.
            literal = [pos for pos, before, after in runs if _bracketed(before, after)]
            runs = [run for run in runs if run[0] not in literal]
            if len(runs) == 1:
                continue  # one literal asterisk, such as the guides' no* marks
        for i, (pos, before, after) in enumerate(runs):
            if i % 2 == 0:
                ok = _left_flanking(before, after) and i + 1 < len(runs)
                if ok:
                    bad += [p for p in literal if pos < p < runs[i + 1][0]]
            else:
                ok = _right_flanking(before, after)
            if not ok:
                bad.append(pos)
    return sorted(bad)


def _problems(label: str, text: str) -> list[str]:
    found = []
    for first, unit in _units(text):
        for pos in _unclosed(unit):
            fragment = unit[max(0, pos - 20):pos + 8].replace("\n", " ")
            found.append(f"{label}:{first + unit.count(chr(10), 0, pos)}: {fragment}")
    return found


def _from_release(text: str, first: tuple[int, int, int] = _FIRST_CHECKED_RELEASE) -> str:
    """The changelog with every line outside the sections from ``first`` on blanked
    (line numbers kept); "" when it has no such section."""
    lines = text.split("\n")
    keep, any_kept = False, False
    for i, line in enumerate(lines):
        m = _RELEASE_HEADING.match(line)
        if m:
            keep = tuple(int(g) for g in m.groups()) >= first
            any_kept = any_kept or keep
        if not keep:
            lines[i] = ""
    return "\n".join(lines) if any_kept else ""


def _documents() -> list:
    return sorted({p for pattern in _DOCS for p in ROOT.glob(pattern)})


@pytest.mark.parametrize(
    ("text", "flagged"),
    [
        ("**`x`**로", True),
        ("**`x`로**", False),
        ("**모두** GTID", False),
        ("**Replace**를", False),
        ("**[ECS Fargate](#ecs-fargate에-배포)**를 쓰세요", True),
        ("**[ECS Fargate](#ecs-fargate에-배포)를** 쓰세요", False),
        ("**Option B（CodeBuild）**を使用", True),
        ("**Option B（CodeBuild）を**使用", False),
        ("노트의 *실행했다면?*을 보세요", True),
        ("노트의 *실행했다면?을* 보세요", False),
        ("기본값 *Append*는", False),
        ("를**`x`**", True),  # an opener after a letter and before punctuation does not open
        ("**열린 채", True),
        ("`a ** b`를 **c**", False),
        ("| `Id` | no* | SG; *One of this / `Cidr` is required. |", False),
        ("```\n**`x`**로\n```", False),
        ("> **`AppUrl`**을 복사", True),
        # A line that starts with an autolink or inline HTML is text, not an HTML block.
        ("<https://console.aws.amazon.com/cloudformation/home> → **\"Create stack\"**을 선택",
         True),
        ("<kbd>Ctrl</kbd>+<kbd>C</kbd> 다음 **`AppUrl`**을 복사", True),
        ("**열린\n<br>\n채**", False),  # one whole tag inside a paragraph continues it
        # A real HTML block is raw up to its end: a blank line, or --> for a comment.
        ("<br>\n**`x`**로", False),
        ("<details>\n**`x`**로\n</details>", False),
        ("<details>\n<summary>S</summary>\n\n**`y`**로\n\n</details>", True),
        ("<!-- type-map: mysql -->\n**`x`**로", True),
        # COUNT(*) is a literal asterisk: the italic next to it is still checked ...
        ("소스를 스캔하는 COUNT(*)와 달리 *Start CDC blocked: …*로 실패합니다", True),
        ("소스를 스캔하는 COUNT(*)와 달리 *Start CDC blocked: …로* 실패합니다", False),
        # ... and inside an italic it closes it (*Exact COUNT(* ...).
        ("*Exact COUNT(*) matched* 입니다", True),
        ("*a* 그리고 *b", True),
    ],
)
def test_the_checker_finds_a_delimiter_that_commonmark_does_not_close(text, flagged) -> None:
    assert bool(_problems("t", text)) is flagged, _problems("t", text)


def test_the_checker_reports_the_line_the_closer_is_on() -> None:
    text = "제목\n\n- **Debezium 소스 커넥터(MySQL 또는\n  PostgreSQL)**가 읽습니다\n"
    assert _problems("f.md", text) == ["f.md:4: MySQL 또는 PostgreSQL)**가 읽습니다"]


def test_bold_and_italic_close_in_every_document() -> None:
    # FAILS WITHOUT THE FIX: 44 places in the Korean and Japanese documents ended a bold or an
    # italic between punctuation and a particle (`**`AppUrl`**을`, `**Option B（CodeBuild）**を`).
    documents = _documents()
    names = {p.relative_to(ROOT).as_posix() for p in documents}
    assert {"docs/manual/ko/05-validation.md", "docs/manual/ja/09-query-validation.md",
            "deploy/DEPLOYMENT.ko.md", "deploy/cdc-stack/README.md", "scripts/README.ko.md",
            "README.ko.md"} <= names
    assert len(documents) >= 45 + 3
    found = []
    for path in documents:
        found += _problems(path.relative_to(ROOT).as_posix(), path.read_text(encoding="utf-8"))
    assert found == []


def test_only_the_changelog_sections_from_v0_1_595_on_are_checked() -> None:
    changelog = "# Changelog\n\n## v0.1.596\n\na\n\n## v0.1.595\n\nb\n\n## v0.1.594\n\nc\n"
    kept = _from_release(changelog)
    assert kept.split("\n")[2:9] == ["## v0.1.596", "", "a", "", "## v0.1.595", "", "b"]
    assert "c" not in kept and "# Changelog" not in kept
    assert len(kept.split("\n")) == len(changelog.split("\n"))
    assert _from_release("# Changelog\n\n## v0.1.594\n\n**`x`**로\n") == ""


@pytest.mark.parametrize("name", _CHANGELOGS)
def test_bold_and_italic_close_in_the_changelog_from_v0_1_595(name: str) -> None:
    sections = _from_release((ROOT / name).read_text(encoding="utf-8"))
    if not sections:
        pytest.skip(f"{name} has no v0.1.595 section yet")
    assert _problems(name, sections) == []
