# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Browser E2E smoke tests — no live infrastructure required.

These drive a real Chromium against the real app and assert the UI actually
renders and its core affordances work, catching "the page is broken / won't
hydrate" regressions that the in-process UI-double unit tests cannot. They do NOT
connect to any source/target, so they run anywhere the app boots.
"""

from __future__ import annotations

from playwright.sync_api import Page, expect


def test_app_loads_with_title(page: Page) -> None:
    assert page.title() == "Aurora DSQL Migration Toolkit"
    # The Connect screen (the landing step) renders its connection actions.
    expect(page.get_by_role("button", name="Test source connection")).to_be_visible()
    expect(page.get_by_role("button", name="Test target connection")).to_be_visible()


def test_workflow_steps_render_in_nav(page: Page) -> None:
    # All five workflow steps + the optional Query Converter tool appear in the
    # left nav (locked until connected, but present).
    for label in (
        "1. Evaluation",
        "2. Schema Conversion",
        "3. Data Migration",
        "4. Validation",
        "5. Cut over",
        "Query Converter",
    ):
        expect(page.get_by_text(label, exact=False).first).to_be_visible()


def test_connect_form_fields_present(page: Page) -> None:
    # Source + target connection inputs are rendered (by aria-label).
    for aria in ("Host", "Port", "Username", "Password", "Cluster endpoint"):
        expect(page.get_by_label(aria, exact=False).first).to_be_visible()


def test_start_over_dialog_opens_and_cancels(page: Page) -> None:
    # The Start over control (a drawer-footer item, not a header button) opens its
    # type-to-confirm dialog and can be dismissed without resetting anything.
    page.get_by_text("Start over", exact=True).first.click()
    expect(page.get_by_text("Start over — reset this session")).to_be_visible()
    page.get_by_role("button", name="Cancel").click()
    expect(page.get_by_text("Start over — reset this session")).to_be_hidden()


def test_first_run_orientation_panel_expands(page: Page) -> None:
    # The "New here?" orientation expansion opens to show guidance.
    page.get_by_text("New here?", exact=False).first.click()
    # An expansion reveals more text; just assert the click did not crash the page
    # and the app is still responsive (title still there).
    expect(page.get_by_role("button", name="Test source connection")).to_be_visible()


def test_locked_step_is_gated_before_connect(page: Page) -> None:
    # The workflow advertises once that its steps are locked until a connection is verified.
    expect(page.get_by_text("Locked until connected")).to_have_count(1)
    expect(page.get_by_text("Locked until connected")).to_be_visible()


def test_no_page_breaks_the_content_security_policy(page_unlocked: Page) -> None:
    # The page may load only what the tool serves. A blocked style, font or image shows as a
    # console error, on the step that needs it.
    refused: list[str] = []
    page_unlocked.on(
        "console",
        lambda message: refused.append(message.text)
        if "Content Security Policy" in message.text
        else None,
    )
    page_unlocked.reload(wait_until="networkidle")
    for step in (
        "1. Evaluation",
        "2. Schema Conversion",
        "3. Data Migration",
        "4. Validation",
        "5. Cut over",
        "Query Converter",
    ):
        page_unlocked.get_by_text(step, exact=False).first.click()
        page_unlocked.wait_for_timeout(800)
    assert refused == []
    # And it is in force: an image of another site is not requested.
    page_unlocked.evaluate(
        "document.body.append(Object.assign(new Image(), {src: 'https://ext.invalid/x.png'}))"
    )
    page_unlocked.wait_for_timeout(300)
    assert len(refused) == 1 and "ext.invalid" in refused[0]
