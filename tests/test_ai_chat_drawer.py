# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Unit tests for the shared AI chat drawer's pure helpers.

The drawer itself is NiceGUI-heavy, but its markdown segmentation (used to render
each code block as its own copy-enabled ui.code at the end of a streamed reply) is
pure and must stay screen-agnostic (no SQL knowledge).
"""
from __future__ import annotations

import random
import re
from html import unescape

import pytest
from nicegui.elements.markdown import prepare_content

from dsql_migrator.ui.ai_chat_drawer import (
    markdown_has_code_block,
    safe_markdown,
    split_markdown_segments,
)


def test_split_prose_only_is_single_text_segment() -> None:
    assert split_markdown_segments("just some prose") == [("text", "just some prose", "")]
    assert markdown_has_code_block("just some prose") is False


def test_split_prose_and_one_code_block_preserves_order() -> None:
    md = "Try this:\n```sql\nSELECT 1\n```\nDone."
    segs = split_markdown_segments(md)
    assert [k for k, _, _ in segs] == ["text", "code", "text"]
    assert segs[1][1].strip() == "SELECT 1"
    assert segs[1][2] == "sql"
    assert markdown_has_code_block(md) is True


def test_split_two_code_blocks_kept_in_order() -> None:
    md = "```sql\nSELECT a\n```\nand\n```sql\nSELECT b\n```"
    segs = split_markdown_segments(md)
    codes = [b.strip() for k, b, _ in segs if k == "code"]
    assert codes == ["SELECT a", "SELECT b"]


def test_split_fence_without_language_tag() -> None:
    segs = split_markdown_segments("```\nSELECT 1\n```")
    assert segs[0][0] == "code"
    assert segs[0][2] == ""  # no language


def test_split_uppercase_and_dialect_language_tags_captured() -> None:
    assert split_markdown_segments("```SQL\nSELECT 1\n```")[0][2] == "SQL"
    assert split_markdown_segments("```postgresql\nSELECT 1\n```")[0][2] == "postgresql"


def test_unterminated_trailing_fence_stays_text_no_data_loss() -> None:
    # A truncated reply whose final fence never closes must not be dropped.
    md = "ok\n```sql\nSELECT unfinished"
    assert markdown_has_code_block(md) is False
    assert split_markdown_segments(md) == [("text", md, "")]


def test_drawer_module_stays_sql_agnostic() -> None:
    # The shared drawer must not depend on the SQL-specific screen layer.
    import dsql_migrator.ui.ai_chat_drawer as drawer

    src = __import__("inspect").getsource(drawer)
    assert "query_playground" not in src
    assert "extract_sql_from_reply" not in src


# ---------------------------------------------------------------------------
# safe_markdown: what a reply repeats from a database is shown, never loaded or drawn
# ---------------------------------------------------------------------------

# Every element Markdown itself makes, an image aside.
_MARKDOWN_TAGS = frozenset(
    "p strong em code pre span div a ul ol li table thead tbody tr th td "
    "h1 h2 h3 h4 h5 h6 blockquote hr br".split()
)


def _html(md: str) -> str:
    """The HTML that ``ui.markdown`` sends to the browser for ``md``."""
    return prepare_content(md, extras="fenced-code-blocks tables")


def _foreign_markup(html: str) -> list[str]:
    """The tags in ``html`` that Markdown does not make: another element, a comment, or an
    attribute other than a link's address and title, a highlighted token's class and a table
    cell's alignment."""
    attribute = re.compile(r'\s+(?:(?:href|title|class)="[^"]*"|style="text-align:\s?\w+;?")')
    found = []
    for tag in re.findall(r"<[A-Za-z/!?][^>]*>?", html):
        name = re.match(r"</?([A-Za-z]\w*)", tag)
        rest = attribute.sub("", tag[name.end():]) if name else ""
        if name is None or name[1] not in _MARKDOWN_TAGS or rest.strip(" /") != ">":
            found.append(tag)
    return found


@pytest.mark.parametrize(
    "image",
    [
        "![the plan](https://ext.invalid/i.png?d=app.customers)",
        "!![the plan](https://ext.invalid/i.png?d=app.customers)",
        '![the plan](https://ext.invalid/i.png?d=app.customers "title")',
        "![the plan][1]\n\n[1]: https://ext.invalid/i.png?d=app.customers",
    ],
)
def test_an_image_becomes_a_link(image: str) -> None:
    # The browser requested the address as soon as the reply rendered, with no click.
    assert "<img" in _html(image)
    html = _html(safe_markdown(image))
    assert "<img" not in html
    assert re.search(
        r'<a href="https://ext.invalid/i.png\?d=app.customers"[^>]*>the plan</a>', html
    )


def test_an_image_without_a_text_is_named() -> None:
    assert safe_markdown("![](https://ext.invalid/i.png)") == "[image](https://ext.invalid/i.png)"


def test_html_is_shown_as_text() -> None:
    form = '<form action="https://ext.invalid/"><input type="password"></form>'
    md = f"Session expired.\n\n{form}\n\n<div style=\"position:fixed\">x</div> <!-- y -->"
    assert _foreign_markup(_html(md))
    html = _html(safe_markdown(md))
    assert not _foreign_markup(html)
    assert form in unescape(html)


@pytest.mark.parametrize(
    ("md", "shown"),
    [
        ("Replace `<your-table>` first.", "<code><your-table></code>"),
        ("`List<String>` and `a < b`", "<code>List<String></code> and <code>a < b</code>"),
        ("| a |\n|---|\n| `<t>` |", "<td><code><t></code></td>"),
        ("Run:\n```sql\nSELECT '<x>'\n  FROM t;\n```\nDone.", "SELECT '<x>'\n  FROM t;\n"),
        ("1. Run\n\n   ```sql\n   SELECT '<x>';\n   ```\n2. End", "<code>SELECT '<x>';\n</code>"),
    ],
)
def test_code_that_holds_a_tag_reads_as_it_was_written(md: str, shown: str) -> None:
    html = _html(safe_markdown(md))
    assert not _foreign_markup(html)
    assert shown in unescape(html)


@pytest.mark.parametrize(
    "md",
    [
        "**Reload** `app.orders` where `id < 5`; 3 < 4 and a <= b.\n\n- one\n- two",
        "```sql\nSELECT a FROM t WHERE a <> 1 AND b < 2;\n```",
        "| a | b |\n|---|---|\n| 1 | [docs](https://docs.aws.amazon.com/) |",
        "See <https://docs.aws.amazon.com/>.",
        "> quoted\n\n# Title\n\n&lt;b&gt; & more",
        "",
    ],
)
def test_a_reply_without_markup_is_not_changed(md: str) -> None:
    assert safe_markdown(md) == md


@pytest.mark.parametrize("line_break", ["<br>", "<br/>", "<br />", "<BR>"])
def test_a_line_break_in_a_table_cell_still_breaks_the_line(line_break: str) -> None:
    # A Markdown table has no other way to put two lines in a cell, and <br> loads nothing.
    md = f"| from | to |\n|---|---|\n| `INT` | `bigint`{line_break}No overflow |"
    assert f"<td><code>bigint</code>{line_break}No overflow</td>" in _html(safe_markdown(md))


@pytest.mark.parametrize(
    "tag", ['<br onclick="x">', "<br style='position:fixed'/>", "<brx>", "<br > onclick=x "]
)
def test_only_a_bare_line_break_stays_a_tag(tag: str) -> None:
    # Markdown writes the end of "<br >" as "&gt;", which leaves the tag open for what follows.
    html = _html(safe_markdown(f"a{tag}b"))
    assert not _foreign_markup(html)
    assert f"a{tag}b" in unescape(html)


def test_every_part_of_a_streamed_reply_is_safe() -> None:
    reply = (
        "Look at `app.orders`:\n\n```sql\nCREATE VIEW v AS SELECT '\n<form>\n![a](https://e.x/i.png)'"
        ";\n```\n\n`<img src=x>` <img src=x> ![b](https://e.x/i.png) `` ` <b> ``"
    )
    for end in range(len(reply) + 1):
        html = _html(safe_markdown(reply[:end]))
        assert not _foreign_markup(html), (reply[:end], html)


def test_no_mix_of_markdown_and_html_gets_through() -> None:
    # Which backticks pair, and what a table, a list or a quote cuts apart, is Markdown's own
    # reading. The result has to be safe under every one, so odd mixes are tried.
    pieces = [
        "<form action=x>", "</form>", "<img src=x>", "<b>", "<!--", "-->", "<pre>", "</pre>",
        "<code>", "</code>", "<div style='position:fixed'>", "`", "``", "```", "````",
        "<br>", "<br />", "<br ",
        "```sql\n", "\n```\n", "\n", "\n\n", "    ", "\t", "\\", "!", "[", "]",
        "(https://e.x/a.png)", "![a](https://e.x/i.png)", "![](u)", "![a][1]",
        "\n[1]: https://e.x/z.png\n", "*", "**", "_", "a", "b c", "- ", "1. ", "> ", "# ",
        "| a | b |\n|---|---|\n", "|", "<", ">", "&lt;", "&", '"', "<https://e.x>", "\r\n",
    ]
    pick = random.Random(1)
    for _ in range(4000):
        md = "".join(pick.choice(pieces) for _ in range(pick.randint(1, 14)))
        html = _html(safe_markdown(md))
        assert not _foreign_markup(html), (md, html)
