# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Shared, screen-agnostic AI-chat helpers (streaming-reply rendering + guardrails).

The per-screen right slide-in drawer this module once built has been superseded by
the persistent, app-wide panel (:mod:`dsql_migrator.ui.ai_panel`), into which every
screen now deep-links. What remains here are the pure, UI-only helpers the panel
reuses -- fenced-code segmentation for a finished reply, the per-message-length
constant, and the ``ChatStreamer`` contract (a streamer returns any object exposing
``available`` / ``markdown`` / ``model_id`` / ``detail`` -- the core
:class:`~dsql_migrator.core.assessment_strategist.ObjectGuidanceOutcome` satisfies
it). Kept a leaf module (no NiceGUI import) so the helpers stay unit-testable.
"""

from __future__ import annotations

import re
from typing import Callable

from dsql_migrator.core.assessment_strategist import ObjectGuidanceOutcome

# Guardrails for the AI chat. Topic scoping is enforced model-side via the
# caller's system prompt, and the transcript sent to the model is separately
# length-capped in the core strategist (so a long conversation stays bounded in
# cost). ``MAX_CHAT_INPUT_CHARS`` caps a SINGLE message: generous enough to paste a
# whole table DDL / SQL statement into the multi-line composer (that is a common
# follow-up), while still bounding one turn -- the model context is trimmed
# elsewhere, so this is a UX/abuse guard, not the cost lever. (The persistent panel
# caps no turns -- bounded context replaced the turn wall.)
MAX_CHAT_INPUT_CHARS = 4000

# A streaming chat turn: given the running transcript and a per-chunk callback,
# stream the reply and return an outcome (available/markdown/model_id/detail).
ChatStreamer = Callable[
    ["list[dict[str, str]]", Callable[[str], None]], ObjectGuidanceOutcome
]

# A COMPLETE fenced code block: optional language tag, newline, body, closing fence.
# Screen-agnostic (any language, not SQL) — the drawer stays generic. Only complete
# blocks match, so a truncated/unterminated trailing fence is left as prose.
_FENCE_RE = re.compile(r"```([\w+-]*)[ \t]*\r?\n(.*?)```", re.DOTALL)


def split_markdown_segments(md: str) -> "list[tuple[str, str, str]]":
    """Split markdown into ordered ("text"|"code", body, language) segments.

    Used to render a finished assistant reply so each fenced code block becomes its
    own component (with a per-block copy button) while surrounding prose stays
    markdown. Generic: matches any language tag (or none), never SQL-specific, so
    the shared drawer keeps no screen knowledge. An unterminated trailing fence is
    not matched and therefore falls through as text (no content is dropped). Pure
    and deterministic. Returns a single ("text", md, "") segment when there are no
    complete code blocks.
    """
    segments: list[tuple[str, str, str]] = []
    pos = 0
    for m in _FENCE_RE.finditer(md or ""):
        if m.start() > pos:
            segments.append(("text", md[pos : m.start()], ""))
        segments.append(("code", m.group(2), (m.group(1) or "").strip()))
        pos = m.end()
    tail = (md or "")[pos:]
    if tail or not segments:
        segments.append(("text", tail, ""))
    return segments


def markdown_has_code_block(md: str) -> bool:
    """True when ``md`` contains at least one COMPLETE fenced code block."""
    return _FENCE_RE.search(md or "") is not None


# A line that opens a fence, as Markdown reads one (at the start of a line, a list item's indent
# allowed) -- not three backticks inside a sentence.
_FENCE_LINE_RE = re.compile(r"^[ \t]*```", re.MULTILINE)


def ends_in_open_fence(md: str) -> bool:
    """True when ``md`` ends inside a code fence it never closed -- a reply cut there, at the
    model's output limit or at the panel's cap. Its last block is the cut one, so no complete
    block before it stands for "the reply's last block" (what a footer takes). Pure."""
    kind, body, _lang = split_markdown_segments(md)[-1]
    return kind == "text" and _FENCE_LINE_RE.search(body) is not None


# What a browser reads as the start of a tag (a backslash is one Markdown may drop; a bare
# <https://...> is Markdown's link, and a bare <br> is the only line break a table cell can
# have), and what Markdown reads as the start of an image, whose address the browser requests
# with no click.
_TAG_RE = re.compile(r"<(?=[A-Za-z/!?\\])(?!https?://[^\s'\"<>]+>)(?![bB][rR](?: ?/)?>)")
_IMAGE_RE = re.compile(r"!+\[(\]?)")
# A complete code block, or a code span within its paragraph.
_CODE_RE = re.compile(
    r"^(?P<indent>[ \t]*)(?P<fence>`{3,})[^`\n]*\n(?P<block>.*?)^[ \t]*(?P=fence)`*[ \t]*$"
    r"|(?<![\\`])(?P<tick>`+)(?!`)(?P<span>(?:(?!\n[ \t]*\n).)+?)(?<!`)(?P=tick)(?!`)",
    re.MULTILINE | re.DOTALL,
)


def safe_markdown(md: str) -> str:
    """``md`` with its HTML shown as text and its images as plain links, for ``ui.markdown``.

    A reply can repeat what a database object says, and the browser would load an image or draw
    a form from it as soon as it renders. Code that holds such text is written as escaped HTML
    here, not left to Markdown: a partial or odd reply can make Markdown read as prose what
    looks like code. So the result holds no tag but ``<pre>``, ``<code>`` and a bare ``<br>``,
    and no image.
    """
    out: list[str] = []
    pos = 0
    for m in _CODE_RE.finditer(md):
        out.append(_plain(md[pos : m.start()]))
        pos = m.end()
        if not (_TAG_RE.search(m[0]) or _IMAGE_RE.search(m[0])):
            out.append(m[0])
        elif m["span"] is not None:
            out.append(f"<code>{_escaped(m['span'].strip())}</code>")
        else:
            indent = m["indent"]
            code = _escaped(re.sub(f"^{indent}", "", m["block"], flags=re.MULTILINE))
            out.append(f"\n{indent}<pre><code>{code}</code></pre>\n")
    out.append(_plain(md[pos:]))
    return "".join(out)


def _plain(prose: str) -> str:
    return _IMAGE_RE.sub(lambda m: "[image]" if m[1] else "[", _TAG_RE.sub("&lt;", prose))


def _escaped(code: str) -> str:
    """``code`` in HTML, with nothing left that Markdown reads as markup."""
    return "".join(c if c.isalnum() or c == " " else f"&#{ord(c)};" for c in code)


__all__ = [
    "MAX_CHAT_INPUT_CHARS",
    "ChatStreamer",
    "split_markdown_segments",
    "markdown_has_code_block",
    "safe_markdown",
]
