# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""A state inside a cell of a ``ui.table``: the look of ``design.render_state``.

A table cell is a Vue template and not Python, so ``render_state`` cannot draw there. The row
carries what :func:`state_cell` returns, and the slot draws it with :func:`state_cell_html`,
so the lists of this page show a state with the same icon, words and color as the rest of it.
"""

from __future__ import annotations

from dsql_migrator.ui.design import STATE_TONES


def state_cell(text: str, tone: str) -> dict[str, str]:
    """The value of a row's field for the state ``text`` with a tone of ``STATE_TONES``."""
    icon, color, text_class = STATE_TONES[tone]
    return {"text": text, "icon": icon, "color": color, "text_class": text_class}


def state_cell_html(field: str, *, inside: str = "") -> str:
    """The Vue markup that draws ``props.row.<field>``, and nothing when that is null.

    One line, never wrapped, and a slightly smaller icon than on the page: the lists are
    dense, and the one with 11 columns has no pixel to spare in a window of 1280 px.
    ``inside`` is markup to add, for a tooltip.
    """
    cell = f"props.row.{field}"
    return (
        f'<span v-if="{cell}" class="inline-flex items-center gap-1 whitespace-nowrap" '
        f':class="{cell}.text_class">'
        f'<q-icon :name="{cell}.icon" :color="{cell}.color" size="14px" />'
        f"{{{{ {cell}.text }}}}{inside}</span>"
    )
