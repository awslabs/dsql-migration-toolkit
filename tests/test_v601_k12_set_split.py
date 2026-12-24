# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""v0.1.601: a MySQL SET of several settings is split wherever it is a statement of its own,
and never in a stored program's body.

v0.1.597 split a MySQL SET of several settings (``SET NAMES utf8mb4, time_zone = '+00:00'``)
into one SET per setting, but only among the input's top-level statements as sqlglot reads
them. Two gaps remained, both from where sqlglot puts a stored program's statements:

* A SET written after a stored program in the same input (``CREATE PROCEDURE p() BEGIN ...
  END; SET NAMES utf8mb4, time_zone = '+00:00'``), which sqlglot reads into the procedure, was
  left as written with a "takes one setting per statement" note -- and a single SET there was
  read as the procedure's own (an unknown name passed as Automatic).
* A SET in a trigger's body, which sqlglot keeps as written only up to its first statement
  (``CREATE TRIGGER ... BEGIN SET NEW.a = 1; SET NAMES utf8mb4, time_zone = '+00:00'; END``),
  was split and rewritten, so the body was no longer the one the source wrote.

Where a statement is -- a program's body, after it, or after a body whose end the converter
could not tell -- now comes from the SQL, as for CREATE INDEX (v0.1.600): a SET after the body
converts as it does written alone; one in the body, or after a body whose end is not known,
is left as written with the statement to run for each setting.
"""

from __future__ import annotations

import pytest

from dsql_migrator.core.models import Classification
from dsql_migrator.core.query_converter import (
    CODE_MYSQL_ONLY_DML,
    CODE_SESSION_SETTING,
    QueryConversionResult,
    QueryConverter,
)

AUTO = Classification.AUTO
MANUAL = Classification.MANUAL


def _convert(sql: str) -> QueryConversionResult:
    return QueryConverter().convert(sql)


def _notes(result: QueryConversionResult) -> "set[tuple[str, Classification, str]]":
    return {(w.code, w.classification, w.message) for w in result.warnings}


# Stored programs sqlglot reads the statements after into: each converts with no note.
_PROGRAMS = [
    "CREATE PROCEDURE p() BEGIN SELECT 1; END",
    "CREATE PROCEDURE p() BEGIN SELECT 1; SELECT 2; END",
    "CREATE PROCEDURE p() BEGIN SELECT 1; END; CREATE PROCEDURE q() BEGIN SELECT 2; END",
    "SELECT 1; CREATE PROCEDURE p() BEGIN SELECT 1; END",
]

# SETs of several, and what each converts to written alone (v0.1.597's split).
_SETS = [
    "SET NAMES utf8mb4, time_zone = '+00:00'",
    "SET search_path = public, application_name = 'x'",
    "SET NAMES utf8mb4, sql_mode = ''",
    "SET GLOBAL sql_mode = '', time_zone = '+00:00'",
    "SET @@global.time_zone = '+00:00', time_zone = '+09:00'",
    # An unknown name after the body is a session setting, not the procedure's variable.
    "SET NAMES utf8mb4, a = 1",
]


@pytest.mark.parametrize("program", _PROGRAMS)
@pytest.mark.parametrize("setting", _SETS)
def test_a_set_of_several_after_a_stored_program_converts_as_written_alone(
    program: str, setting: str
) -> None:
    result = _convert(f"{program}; {setting}")
    before, alone = _convert(program), _convert(setting)
    assert before.warnings == [] and before.classification is AUTO
    assert result.converted_sql == f"{before.converted_sql}; {alone.converted_sql}"
    assert result.classification is alone.classification
    assert _notes(result) == _notes(alone)
    assert "This SET also sets" not in str(_notes(result))


def test_the_commonest_init_sql_after_a_procedure_is_automatic() -> None:
    result = _convert(
        "CREATE PROCEDURE p() BEGIN SELECT 1; END; SET NAMES utf8mb4, time_zone = '+00:00'"
    )
    assert result.converted_sql == (
        "CREATE PROCEDURE p() AS BEGIN SELECT 1; END; "
        "SET client_encoding = 'UTF8'; SET TIME ZONE 'UTC'"
    )
    assert result.classification is AUTO
    assert result.warnings == []


def test_a_single_set_after_a_procedure_is_not_read_as_the_procedures_variable() -> None:
    # Written alone, SET a = 1 is flagged: a is no Aurora DSQL parameter.
    result = _convert("CREATE PROCEDURE p() BEGIN SELECT 1; END; SET a = 1")
    alone = _convert("SET a = 1")
    assert alone.classification is MANUAL
    assert result.converted_sql == "CREATE PROCEDURE p() AS BEGIN SELECT 1; END; SET a = 1"
    assert result.classification is MANUAL
    assert _notes(result) == _notes(alone)


def test_a_set_in_the_body_is_left_and_the_same_set_after_it_is_split() -> None:
    setting = "SET NAMES utf8mb4, time_zone = '+00:00'"
    result = _convert(f"CREATE PROCEDURE p() BEGIN {setting}; END; {setting}")
    assert result.converted_sql == (
        f"CREATE PROCEDURE p() AS BEGIN {setting}; END; "
        "SET client_encoding = 'UTF8'; SET TIME ZONE 'UTC'"
    )
    # The body's SET keeps its notes: the statement to run for each setting.
    assert result.classification is MANUAL
    messages = sorted(w.message for w in result.warnings)
    assert len(messages) == 2
    assert messages[0].startswith("This SET also sets NAMES. ")
    assert messages[1].startswith("This SET also sets time_zone. ")


@pytest.mark.parametrize(
    "setting",
    [
        "SET NAMES utf8mb4, time_zone = '+00:00'",
        "SET @x = 1, @y = 2",
        "SET search_path = public, application_name = 'x'",
    ],
)
def test_a_set_of_several_in_a_triggers_body_is_left_as_written(setting: str) -> None:
    # sqlglot keeps a trigger as written up to its first statement and reads the body's later
    # statements as statements of their own: the body is still the trigger's.
    sql = f"CREATE TRIGGER tr BEFORE INSERT ON t FOR EACH ROW BEGIN SET NEW.a = 1; {setting}; END"
    result = _convert(sql)
    assert result.converted_sql == sql
    assert result.classification is MANUAL


def test_a_set_after_a_triggers_body_is_split() -> None:
    body = "CREATE TRIGGER tr BEFORE INSERT ON t FOR EACH ROW BEGIN SET NEW.a = 1, NEW.b = 2; END"
    result = _convert(f"{body}; SET search_path = public, application_name = 'x'")
    assert result.converted_sql == (
        f"{body}; SET search_path = public; SET application_name = 'x'"
    )


@pytest.mark.parametrize(
    "program",
    [
        # A body whose end the converter cannot tell: the SET after it may be the body's.
        "CREATE PROCEDURE p() BEGIN SELECT 1; END WHILE",
        "CREATE TRIGGER tr BEFORE INSERT ON t FOR EACH ROW BEGIN SET NEW.a = 1; END WHILE",
    ],
)
def test_a_set_after_a_body_whose_end_is_not_known_is_left_as_written(program: str) -> None:
    setting = "SET search_path = public, application_name = 'x'"
    result = _convert(f"{program}; {setting}")
    assert result.converted_sql.endswith(f"; {setting}")
    messages = [w.message for w in result.warnings if w.code == CODE_SESSION_SETTING]
    assert any(m.startswith("This SET also sets application_name. ") for m in messages)
    assert any(m.startswith("This SET also sets search_path. ") for m in messages)


# UPDATE / DELETE IGNORE, put back by the statement's place: a SET split after a body moves the
# IGNOREs after it, and not the ones before it.
@pytest.mark.parametrize(
    ("sql", "converted"),
    [
        (
            "CREATE PROCEDURE p() BEGIN SELECT 1; SELECT 2; END; "
            "SET NAMES utf8mb4, time_zone = '+00:00'; UPDATE IGNORE t SET a = 1",
            "CREATE PROCEDURE p() AS BEGIN SELECT 1; SELECT 2; END; "
            "SET client_encoding = 'UTF8'; SET TIME ZONE 'UTC'; UPDATE IGNORE t SET a = 1",
        ),
        (
            "CREATE PROCEDURE p() BEGIN SELECT 1; END; DELETE IGNORE FROM t; "
            "SET NAMES utf8mb4, time_zone = '+00:00', search_path = public; "
            "UPDATE IGNORE t SET a = 1",
            "CREATE PROCEDURE p() AS BEGIN SELECT 1; END; DELETE IGNORE FROM t; "
            "SET client_encoding = 'UTF8'; SET TIME ZONE 'UTC'; SET search_path = public; "
            "UPDATE IGNORE t SET a = 1",
        ),
        # A split before the program and one after it.
        (
            "SET NAMES utf8mb4, time_zone = '+00:00'; CREATE PROCEDURE p() BEGIN SELECT 1; END; "
            "SET search_path = public, application_name = 'x'; DELETE IGNORE FROM t",
            "SET client_encoding = 'UTF8'; SET TIME ZONE 'UTC'; "
            "CREATE PROCEDURE p() AS BEGIN SELECT 1; END; "
            "SET search_path = public; SET application_name = 'x'; DELETE IGNORE FROM t",
        ),
    ],
)
def test_an_ignore_after_a_set_split_after_a_body_moves_with_it(sql: str, converted: str) -> None:
    result = _convert(sql)
    assert result.converted_sql == converted
    assert CODE_MYSQL_ONLY_DML in {w.code for w in result.warnings}


def test_a_set_in_a_procedures_body_still_reads_an_unknown_name_as_its_variable() -> None:
    # Guard: in the body, SET v = 1 most likely sets a variable the procedure DECLAREs.
    result = _convert("CREATE PROCEDURE p() BEGIN SET v = 1; END")
    assert result.converted_sql == "CREATE PROCEDURE p() AS BEGIN SET v = 1; END"
    assert result.warnings == []


# -- The manual (9.1) -----------------------------------------------------------------------

_BODY_SENTENCE = {
    "en": "One in a stored program's body is left as written, flagged with the statement to run "
    "for each setting.",
    "ko": "저장 프로그램 본문 안의 이런 `SET`은 쓴 그대로 두고, 설정마다 따로 실행할 문장과 함께 "
    "표시합니다.",
    "ja": "ストアドプログラムの本体の中のものは書かれたまま残り、設定ごとに個別に実行する文を添えて"
    "フラグが付きます。",
}


@pytest.mark.parametrize("lang", ["en", "ko", "ja"])
def test_9_1_says_a_set_of_several_in_a_body_is_left_as_written(lang: str) -> None:
    from tests.test_g25_docs import _flat, _has, _page
    from tests.test_manual_v597 import _SENTENCES_9_1

    text = _page(lang, "09-query-validation.md")
    section = text.split(_flat(lang, "## 9.1"), 1)[1].split(_flat(lang, "## 9.2"), 1)[0]
    assert _has(lang, section, _BODY_SENTENCE[lang]), lang
    # Right after the sentence on the split.
    split = _flat(lang, _SENTENCES_9_1["set_split"][lang]).strip()
    body = _flat(lang, _BODY_SENTENCE[lang]).strip()
    assert section.index(body) == section.index(split) + len(split) + (lang != "ja"), lang


def test_fact_the_body_sentence_holds_for_each_stored_program_sqlglot_reads() -> None:
    # A procedure's body and a trigger's: left as written, a note naming the statement to run.
    for sql, written in [
        (
            "CREATE PROCEDURE p() BEGIN SET NAMES utf8mb4, time_zone = '+00:00'; END",
            "CREATE PROCEDURE p() AS BEGIN SET NAMES utf8mb4, time_zone = '+00:00'; END",
        ),
        (
            "CREATE TRIGGER tr BEFORE INSERT ON t FOR EACH ROW BEGIN SET NEW.a = 1; "
            "SET NAMES utf8mb4, time_zone = '+00:00'; END",
            "CREATE TRIGGER tr BEFORE INSERT ON t FOR EACH ROW BEGIN SET NEW.a = 1; "
            "SET NAMES utf8mb4, time_zone = '+00:00'; END",
        ),
    ]:
        result = _convert(sql)
        assert result.converted_sql == written
        assert result.classification is MANUAL
        messages = [w.message for w in result.warnings]
        assert any("run SET TIME ZONE 'UTC' as a statement of its own" in m for m in messages)
        assert any(
            "run SET client_encoding = 'UTF8' as a statement of its own" in m for m in messages
        )
