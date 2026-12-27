# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""v0.1.593 A8: the manual's cut-over and setup advice, in every language.

- Aurora DSQL's point-in-time recovery is off by default and its recovery window opens only
  when it is turned on, so the rollback anchor (chapter 10.5, quoting the Cut over notice)
  and FAQ Q28 say to turn it on, or take an AWS Backup, before the repoint; a restore is a
  new cluster with a new endpoint.
- The PostgreSQL 18 preview (`MVR.2026.1`) runs only on an ephemeral cluster (no backups or
  point-in-time recovery, deleted with its data within 7 days), so chapter 1 says to migrate
  onto the generally available version (`MVR.2025.1`).
- The ~20,000 rows/s of one key range was measured in October 2026, before Aurora DSQL's
  November 2026 storage upgrade: its first mention in each chapter (and in each of 7.1, 7.2
  and 7.5) says so, and so does every README line that gives it (the Settings and config
  texts are pinned in tests/test_p3_in_flight_caps.py).

v0.1.595 D3: chapter 10's cut-over runbooks and rollback anchor say "the source", since a
PostgreSQL source follows the same steps (only the foreign-key bullet is MySQL-only), and
1.1 (the manual index links to it) names what CDC runs on a PostgreSQL source too.

v0.1.595 D4: 7.5's conditions box and chapter 12's intro say when their figures were
measured: Full Load in October 2026 and CDC in July 2026, both before the November 2026
storage upgrade.

v0.1.595 D6: two settings the manual did not name. 7.2's Full Load table lists
DSQL_MIGRATOR_FULL_LOAD_OCC_MAX_ATTEMPTS (its default, bounds and the longest wait are the
code's), and FAQ Q29 describes the CDC source secret and DSQL_MIGRATOR_CDC_SECRET_KMS_KEY_ID.
7.2's local-run note says to export the settings in the shell, as Q29 does: the app reads
them from the environment, never from `.env`, which only prefills the Connect screen.

Fact pins over the flattened text (ja's has no spaces), so a re-wrap does not break them.
"""

from __future__ import annotations

import re

import pytest

from tests.test_g25_docs import LANGS, MANUAL, ROOT, _flat, _has, _page

_README = {  # the environment-variable table is in the deployment reference
    "en": "deploy/REFERENCE.md", "ko": "deploy/REFERENCE.ko.md", "ja": "deploy/REFERENCE.ja.md"}

_PITR = {
    "en": ("point-in-time recovery", "off by default", "AWS Backup",
           "new cluster with a new endpoint"),
    "ko": ("특정 시점 복구(point-in-time recovery)", "꺼져 있", "AWS Backup",
           "새 엔드포인트를 가진 새 클러스터"),
    "ja": ("ポイントインタイムリカバリ (point-in-time recovery)", "既定では無効", "AWS Backup",
           "新しいエンドポイントを持つ新しいクラスター"),
}
_SEVEN_DAYS = {"en": "within 7 days", "ko": "7일 이내", "ja": "7 日以内"}
_NO_PITR = {"en": "no backups or point-in-time recovery", "ko": "백업도 특정 시점 복구도 없고",
            "ja": "バックアップもポイントインタイムリカバリもなく"}
_UPGRADE = {"en": "November 2026 storage upgrade", "ko": "2026년 11월 스토리지 업그레이드",
            "ja": "2026 年 11 月のストレージアップグレード"}


def _rollback_anchor(lang: str) -> str:
    text = _page(lang, "10-cut-over.md")
    return text.split(_flat(lang, "## 10.5").strip(), 1)[1]


def _faq_q28(lang: str) -> str:
    text = _page(lang, "11-customer-faq.md")
    return text.split("**Q28.", 1)[1].split("**Q29.", 1)[0]


def test_the_english_rollback_anchor_quotes_the_cut_over_notice(monkeypatch) -> None:
    # The Cut over screen's rollback notice is what the manual mirrors: both give the same
    # point-in-time recovery facts.
    from dsql_migrator.ui.data_migration import MigrationType

    from tests.test_g127_cutover_identity_review import _standalone_screen

    body, _runner = _standalone_screen(monkeypatch, MigrationType.FULL_LOAD_ONLY)
    lines = body.split("\n")
    notice = lines[lines.index("Keep the source as your rollback anchor") + 1]
    (sentence,) = re.findall(r"Turn on point-in-time recovery[^.]*\.", notice)
    for fact in _PITR["en"]:
        assert fact in sentence and _has("en", _rollback_anchor("en"), fact), fact


@pytest.mark.parametrize("lang", LANGS)
def test_the_rollback_anchor_and_faq_q28_say_to_turn_on_point_in_time_recovery(lang) -> None:
    # FAILS WITHOUT THE FIX: neither said anything about restoring Aurora DSQL itself.
    for where, text in (("10.5", _rollback_anchor(lang)), ("Q28", _faq_q28(lang))):
        for fact in _PITR[lang]:
            assert _has(lang, text, fact), (lang, where, fact)


# Chapter 10's one bullet that is about a MySQL source only, in every language.
_MYSQL_ONLY_BULLET = ("- **I've cut over**", "- **For some keys from a MySQL source",
                      "- **MySQL 소스의 일부 키는", "- **MySQL ソースの一部のキーでは")
_ONE_WAY = {"en": "this tool replicates only from the source to Aurora DSQL", "ko": "이 도구는 소스에서 Aurora DSQL로만 복제",
            "ja": "このツールが複製するのは、ソースから Aurora DSQL への方向だけ"}


def _chapter_10_lines(lang: str) -> list:
    text = (MANUAL / lang / "10-cut-over.md").read_text(encoding="utf-8")
    assert "\n## 10.5" in text, lang
    return text.splitlines()


@pytest.mark.parametrize("lang", LANGS)
def test_the_cut_over_runbooks_say_the_source_for_either_engine(lang) -> None:
    # FAILS WITHOUT THE FIX: 10.3's intro, both runbooks and the rollback anchor said
    # "MySQL" for the source, though a PostgreSQL source follows the same steps.
    lines = _chapter_10_lines(lang)
    (start,) = [i for i, line in enumerate(lines) if line.lstrip().startswith(_MYSQL_ONLY_BULLET)]
    end = start + 1
    while end < len(lines) and lines[end].strip() and not re.match(r"\s*(- |\d+\. )", lines[end]):
        end += 1
    assert "MySQL" in " ".join(lines[start:end]), lang
    rest = lines[:start] + lines[end:]
    assert [line for line in rest if "MySQL" in line] == [], lang


@pytest.mark.parametrize("lang", LANGS)
def test_the_rollback_anchor_names_no_engine(lang) -> None:
    # FAILS WITHOUT THE FIX: "keep the MySQL source frozen" and "replicates MySQL → DSQL".
    # (Its point-in-time recovery facts are pinned above.)
    anchor = _rollback_anchor(lang)
    assert "MySQL" not in anchor, lang
    assert _has(lang, anchor, _ONE_WAY[lang]), lang


_READ_ONLY = {"en": "The tool never writes your source's data", "ko": "도구는 소스의 데이터를 절대 바꾸지 않습니다",
              "ja": "ツールがソースのデータに書き込むことはありません"}
_STALE_READ_ONLY = {"en": "your MySQL source's data", "ko": "MySQL 소스의 데이터", "ja": "MySQL ソースのデータ"}
_SETUP_ANCHOR = {"en": "(01-setup.md#11-prerequisites)", "ko": "(01-setup.md#11-사전-요구사항)",
                 "ja": "(01-setup.md#11-前提条件)"}
_PG_SOURCE_WRITES = {
    "en": ("creates a logical replication slot, and a publication",
           "drops both when you delete the CDC infrastructure",
           "adds a table you select after the Full Load to the publication",
           "`REPLICA IDENTITY FULL` on a table whose key you changed"),
    "ko": ("논리 복제 슬롯을 만들고", "publication을 만듭니다", "인프라를 삭제할 때 둘 다 삭제",
           "뒤에 선택한 테이블은 publication에 추가",
           "키를 바꾼 테이블에는 `REPLICA IDENTITY FULL`을 설정"),
    "ja": ("論理レプリケーションスロットと、移行するテーブルだけを含む publication を作成",
           "CDC インフラを削除するときに削除", "Full Load の後に選択したテーブルを publication に追加",
           "キーを変更したテーブルに `REPLICA IDENTITY FULL` を設定"),
}


@pytest.mark.parametrize("lang", LANGS)
def test_setup_names_what_cdc_runs_on_either_source(lang) -> None:
    # FAILS WITHOUT THE FIX: 10.4 said the tool never writes "your MySQL source's data" and
    # that its one statement beyond reads is MySQL's FLUSH BINARY LOGS, leaving out the
    # replication slot and publication PostgreSQL CDC creates on the source. The step 13
    # review follow-up adds the ADD TABLE of a table selected after the Full Load (1.1 and
    # chapter 0 list it; the first D3 version of 10.4 left it out). 10.4 is gone: the manual
    # index says the tool never writes the source's data and links to 1.1, which has the list.
    index = _page(lang, "README.md")
    assert _has(lang, index, _READ_ONLY[lang]) and _SETUP_ANCHOR[lang] in index, lang
    assert not _has(lang, index, _STALE_READ_ONLY[lang]), lang
    raw = (MANUAL / lang / "01-setup.md").read_text(encoding="utf-8")
    setup = _flat(lang, raw.split("\n## 1.1 ", 1)[1].split("\n## 1.2 ", 1)[0])
    assert _has(lang, setup, "`FLUSH BINARY LOGS`") and "`gtid_mode`" in setup, lang
    for fact in _PG_SOURCE_WRITES[lang]:
        assert _has(lang, setup, fact), (lang, fact)


@pytest.mark.parametrize("lang", LANGS)
def test_setup_says_the_postgresql_18_preview_is_no_migration_target(lang) -> None:
    # FAILS WITHOUT THE FIX: chapter 1 named no Aurora DSQL version.
    text = _page(lang, "01-setup.md")
    assert "`MVR.2025.1`" in text and "`MVR.2026.1`" in text, lang
    assert _has(lang, text, _SEVEN_DAYS[lang]), lang
    assert _has(lang, text, _NO_PITR[lang]), lang


def _first_mention_is_dated(lang: str, text: str) -> bool:
    """The first "20,000" in ``text`` has the storage-upgrade date close by (before it in
    chapter 7.1's table cell, after it everywhere else)."""
    at = text.index("20,000")
    return _flat(lang, _UPGRADE[lang]).strip() in text[max(0, at - 250) : at + 400]


@pytest.mark.parametrize("lang", LANGS)
def test_the_one_key_range_figure_is_dated(lang) -> None:
    # FAILS WITHOUT THE FIX: "about 20,000 rows/s" read as a standing property of Aurora DSQL,
    # though it was measured before the November 2026 storage upgrade.
    for page in ("03-full-load.md", "11-customer-faq.md", "12-performance-test-results.md"):
        assert _first_mention_is_dated(lang, _page(lang, page)), (lang, page)
    chapter_7 = _page(lang, "07-performance-and-tuning.md")
    for start, end in (("## 7.1", "## 7.2"), ("## 7.2", "## 7.3"), ("## 7.5", None)):
        section = chapter_7.split(_flat(lang, start), 1)[1]
        if end is not None:
            section = section.split(_flat(lang, end), 1)[0]
        # 7.1 may leave the figure to 7.2.
        if start != "## 7.1" or "20,000" in section:
            assert _first_mention_is_dated(lang, section), (lang, start)


@pytest.mark.parametrize("lang", LANGS)
def test_the_readme_dates_the_one_key_range_figure(lang) -> None:
    # FAILS WITHOUT THE FIX: the environment-variable table's Batches per table row gave the
    # figure undated, contradicting the manual it links to.
    lines = [line for line in (ROOT / _README[lang]).read_text(encoding="utf-8").splitlines()
             if "20,000" in line]
    assert any(line.startswith("| `DSQL_MIGRATOR_FULL_LOAD_BATCH_PARALLELISM` |")
               for line in lines), lang
    for line in lines:
        assert _has(lang, _flat(lang, line), _UPGRADE[lang]), (lang, line[:80])


_OCTOBER = {"en": "October 2026", "ko": "2026년 10월", "ja": "2026 年 10 月"}
# Chapter 12 dates each data path: its Full Load runs are from October 2026, its CDC runs
# (the ~21,000 / ~26,000 rows/s of the sink) from July 2026.
_PATH_DATES = {
    "en": ("The Full Load runs were measured in October 2026", "the CDC runs in July 2026"),
    "ko": ("Full Load 실행은 2026년 10월", "CDC 실행은 2026년 7월"),
    "ja": ("Full Load の実行は 2026 年 10 月", "CDC の実行は 2026 年 7 月"),
}


@pytest.mark.parametrize("lang", LANGS)
def test_the_measured_conditions_of_7_5_are_dated(lang) -> None:
    # FAILS WITHOUT THE FIX: 7.5's conditions box gave the setup of its table but not when
    # it was measured, so its figures read as what a run gives today.
    raw = (MANUAL / lang / "07-performance-and-tuning.md").read_text(encoding="utf-8")
    lead = raw.split("\n## 7.5", 1)[1].split("\n|", 1)[0]  # up to the section's first table
    (box,) = [_flat(lang, para) for para in lead.split("\n\n") if para.lower().startswith("> [!note]")]
    assert _has(lang, box, _UPGRADE[lang]) and _has(lang, box, _OCTOBER[lang]), lang


@pytest.mark.parametrize("lang", LANGS)
def test_the_performance_appendix_dates_each_data_path(lang) -> None:
    # FAILS WITHOUT THE FIX: chapter 12's intro dated neither path, and its CDC figures are
    # three months older than its Full Load ones.
    raw = (MANUAL / lang / "12-performance-test-results.md").read_text(encoding="utf-8")
    intro = _flat(lang, raw.split("\n## ", 1)[0])
    assert _has(lang, intro, _UPGRADE[lang]), lang
    for fact in _PATH_DATES[lang]:
        assert _has(lang, intro, fact), (lang, fact)


def _field_bounds(name: str) -> tuple:
    from dsql_migrator.config import AppConfig

    field = AppConfig.model_fields[name]
    bounds = {
        kind: getattr(meta, kind)
        for meta in field.metadata
        for kind in ("ge", "le")
        if getattr(meta, kind, None) is not None
    }
    return field.default, bounds["ge"], bounds["le"]


def _longest_batch_wait(attempts: int) -> float:
    """The most a batch can sleep over ``attempts`` tries: one jittered, capped backoff
    (``with_occ_retry``) before each retry, at the batched loader's base delay."""
    import inspect

    from dsql_migrator.core.batched_import import BatchedImporter
    from dsql_migrator.core.occ import DEFAULT_MAX_DELAY_SECONDS, with_occ_retry

    base = inspect.signature(BatchedImporter).parameters["occ_base_delay"].default
    cap = inspect.signature(with_occ_retry).parameters["max_delay"].default
    assert cap == DEFAULT_MAX_DELAY_SECONDS
    return sum(min(cap, base * 2**retry) for retry in range(attempts - 1))


_ABOUT_SECONDS = {"en": "about {} s", "ko": "약 {}초", "ja": "約 {} 秒"}


def _batch_retry_row(lang: str) -> str:
    """7.2's Full Load row for the per-batch retry budget, led by the code's default and
    bounds."""
    default, low, high = _field_bounds("full_load_occ_max_attempts")
    raw = (MANUAL / lang / "07-performance-and-tuning.md").read_text(encoding="utf-8")
    table = raw.split("\n## 7.2", 1)[1].split("\n### Full Load\n", 1)[1].split("\n### ", 1)[0]
    head = f"| `DSQL_MIGRATOR_FULL_LOAD_OCC_MAX_ATTEMPTS` | {default} | {low}–{high} | "
    (row,) = [line for line in table.splitlines() if line.startswith(head)]
    return row


@pytest.mark.parametrize("lang", LANGS)
def test_the_full_load_table_lists_the_batch_retry_budget(lang) -> None:
    # FAILS WITHOUT THE FIX: 7.2's Full Load table had no row for the per-batch retry
    # budget, though it is read from the environment and decides when a batch gives up.
    row = _batch_retry_row(lang)
    default = _field_bounds("full_load_occ_max_attempts")[0]
    wait = _ABOUT_SECONDS[lang].format(round(_longest_batch_wait(default)))
    assert _has(lang, _flat(lang, row), wait), (lang, wait)
    assert "**Retry unfinished tables**" in row, lang


_NEW_CONNECTION = {"en": "new connection", "ko": "새 연결", "ja": "新しい接続"}


@pytest.mark.parametrize("lang", LANGS)
def test_the_batch_retry_row_does_not_say_a_conflict_reconnects(lang) -> None:
    # FAILS WITHOUT THE FIX (step 15 review): the row said every retry, a 40001 conflict's
    # included, runs on a new connection. The loader keeps an idle connection after a
    # conflict and retries on it (tests/test_p4c_keep_connection.py); only XX000 and a lost
    # connection are reconnected, as 7's "When a write fails" says.
    from types import SimpleNamespace

    import psycopg

    from dsql_migrator.core.batched_import import _session_survives

    class _Conflict(Exception):
        sqlstate = "40001"

    idle = SimpleNamespace(
        closed=False, broken=False,
        info=SimpleNamespace(transaction_status=psycopg.pq.TransactionStatus.IDLE),
    )
    assert _session_survives(_Conflict("OC000"), idle)
    assert not _has(lang, _flat(lang, _batch_retry_row(lang)), _NEW_CONNECTION[lang]), lang


_STACK_NAME = {"en": "<CDC stack name>", "ko": "<CDC 스택 이름>", "ja": "<CDC スタック名>"}


def _faq_q29(lang: str) -> str:
    return _page(lang, "11-customer-faq.md").split("**Q29.", 1)[1].split("**Q30.", 1)[0]


@pytest.mark.parametrize("lang", LANGS)
def test_faq_q29_describes_the_cdc_source_secret_and_its_kms_key(lang) -> None:
    # FAILS WITHOUT THE FIX: Q29 named neither the secret Deploy CDC infrastructure creates
    # for a password-connected source nor the setting that picks its KMS key, and no stack
    # grants the key policy a customer managed key needs.
    from dsql_migrator.config import AppConfig
    from dsql_migrator.core.secrets import cdc_source_secret_name

    assert "DSQL_MIGRATOR_CDC_SECRET_KMS_KEY_ID" in (
        AppConfig.model_fields["cdc_secret_kms_key_id"].description
    )
    q29 = _faq_q29(lang)
    for fact in (
        f"`{cdc_source_secret_name(_STACK_NAME[lang])}`",
        "**Deploy CDC infrastructure**",
        "**Delete CDC infrastructure**",
        "`DSQL_MIGRATOR_CDC_SECRET_KMS_KEY_ID`",
        "`aws/secretsmanager`",
        "`kms:GenerateDataKey`",
        "`kms:Decrypt`",
        "`kms:CallerAccount`",
        "`kms:ViaService`",
        "`/etc/dsql-migrator.env`",
    ):
        assert _has(lang, q29, fact), (lang, fact)


# What Q29 says about when the KMS key applies: {days} is the teardown's recovery window.
_KEY_AT_CREATE = {
    "en": (
        "The setting applies only when the secret is created",
        "secret that already exists keeps its key",
        "scheduled for deletion less than {days} days ago also keeps its key",
        "before the first **Deploy CDC infrastructure**",
    ),
    "ko": (
        "이 설정은 시크릿을 새로 만들 때만 적용됩니다",
        "이미 있는 시크릿은 원래 키를 그대로 씁니다",
        "삭제를 예약한 지 {days}일이 지나지 않은 시크릿도 원래 키를 그대로 씁니다",
        "첫 **Deploy CDC infrastructure** 전에 `DSQL_MIGRATOR_CDC_SECRET_KMS_KEY_ID`를",
    ),
    "ja": (
        "この設定が適用されるのは、シークレットを新しく作成するときだけです",
        "すでにあるシークレットのキーは変わりません",
        "削除をスケジュールしてから {days} 日たっていないシークレットも、キーは変わりません",
        "最初の **Deploy CDC infrastructure** の前に、`DSQL_MIGRATOR_CDC_SECRET_KMS_KEY_ID` に",
    ),
}


@pytest.mark.parametrize("lang", LANGS)
def test_faq_q29_says_the_kms_key_applies_only_to_a_new_secret(lang) -> None:
    # FAILS WITHOUT THE FIX (step 15 review): Q29 said the key "is used only when the
    # secret is created" -- false read literally (every read decrypts with it) -- and never
    # said that an existing secret keeps its key, nor that one a teardown scheduled for
    # deletion is restored, old key included, by the next deploy inside the recovery window.
    import inspect

    from dsql_migrator.core import cdc_deployer
    from dsql_migrator.core.secrets import delete_source_secret

    from tests.test_secrets import _ensure, _FakeProvisionClient

    # The code first: a new secret gets the key; a scheduled one is restored and only its
    # value rewritten (the fake's put_secret_value takes no KmsKeyId and has no update).
    created = _FakeProvisionClient()
    _ensure(created, kms_key_id="alias/cdc-source")
    assert created.create_calls[0]["KmsKeyId"] == "alias/cdc-source"
    restored = _FakeProvisionClient(deletion_pending=True)
    _ensure(restored, kms_key_id="alias/cdc-source")
    assert restored.restore_calls and restored.put_calls
    # The teardown takes delete_source_secret's default recovery window.
    days = inspect.signature(delete_source_secret).parameters["recovery_window_in_days"].default
    assert "recovery_window_in_days" not in inspect.getsource(cdc_deployer)

    q29 = _faq_q29(lang)
    for fact in _KEY_AT_CREATE[lang]:
        phrase = fact.format(days=days)
        assert _has(lang, q29, phrase), (lang, phrase)


_COOKIE_SECRET = {"en": "cookie-signing secret", "ko": "쿠키 서명 시크릿", "ja": "クッキー署名シークレット"}


@pytest.mark.parametrize("lang", LANGS)
def test_faq_q29_adds_the_ec2_line_without_opening_the_env_file(lang) -> None:
    # FAILS WITHOUT THE FIX (step 15 review): Q29 said to "add it to /etc/dsql-migrator.env",
    # so an operator opened the file in an editor or with cat and showed the cookie-signing
    # secret it also holds, on screen and in the Session Manager log. The deployment guide
    # appends a line without opening the file; the host's unit reads that file.
    template = (ROOT / "deploy" / "cloudformation-ec2.yaml").read_text(encoding="utf-8")
    env_file = template.split("cat > /etc/dsql-migrator.env <<EOF\n", 1)[1].split("EOF\n", 1)[0]
    assert "DSQL_MIGRATOR_STORAGE_SECRET=" in env_file
    assert "cat > /etc/systemd/system/dsql-migrator.service" in template
    assert "EnvironmentFile=/etc/dsql-migrator.env" in template

    q29 = _faq_q29(lang)
    for fact in (
        "echo 'DSQL_MIGRATOR_CDC_SECRET_KMS_KEY_ID=<key>' | "
        "sudo tee -a /etc/dsql-migrator.env >/dev/null",
        "`sudo systemctl restart dsql-migrator`",
        _COOKIE_SECRET[lang],
    ):
        assert _has(lang, q29, fact), (lang, fact)


# 7.2's local-run note: what to do, in each language.
_LOCAL_RUN = {
    "en": (
        "export them in the shell you launch `dsql-migration-toolkit ui` from. The app does not "
        "read these settings from `.env`."
    ),
    "ko": (
        "`dsql-migration-toolkit ui`를 실행하는 셸에서 export 하세요. 앱은 이 설정을 `.env`에서 "
        "읽지 않습니다."
    ),
    "ja": (
        "`dsql-migration-toolkit ui` を起動するシェルで export してください。アプリは、これらの設定を "
        "`.env` からは読みません。"
    ),
}
_STALE_LOCAL_RUN = {
    "en": "in your shell or `.env`", "ko": "셸이나 `.env`에", "ja": "シェルまたは `.env` に",
}


@pytest.mark.parametrize("lang", LANGS)
def test_the_local_run_note_says_env_settings_are_not_read_from_dotenv(
    lang, monkeypatch, tmp_path
) -> None:
    # FAILS WITHOUT THE FIX (final review, finding 6): 7.2 said to set the variables "in your
    # shell or .env", and FAQ Q29 that the app does not read them from .env. Q29 is right: the
    # engine's settings come from load_config(), which reads the process environment only;
    # .env feeds only the Connect form's prefill.
    from dsql_migrator.config import load_config

    monkeypatch.chdir(tmp_path)
    variable = "DSQL_MIGRATOR_FULL_LOAD_OCC_MAX_ATTEMPTS"
    (tmp_path / ".env").write_text(f"{variable}=50\n", encoding="utf-8")
    monkeypatch.delenv(variable, raising=False)
    default = _field_bounds("full_load_occ_max_attempts")[0]
    assert default != 50 and load_config().full_load_occ_max_attempts == default

    chapter = _page(lang, "07-performance-and-tuning.md")
    assert _has(lang, chapter, _LOCAL_RUN[lang]), lang
    assert not _has(lang, chapter, _STALE_LOCAL_RUN[lang]), lang
