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

Where a statement is -- a program's body or after it -- now comes from the SQL, as for CREATE
INDEX (v0.1.600): a SET after the body converts as it does written alone; one in the body is
left as written with the statement to run for each setting. After a body whose end the
converter could not tell, the SQL does not tell either: a statement there is read as sqlglot
reads it, as before (the program's when read into it, else one of its own, every note kept).

The transaction statements after a body are read the same way. A SET TIME ZONE in a
``BEGIN ... COMMIT`` after a body was graded Automatic with no note (the split SET newly, a
single one already): it keeps the note it gets written alone, that Aurora DSQL undoes it if
the transaction does not commit. A ``COMMIT AND CHAIN`` after a body, which Aurora DSQL
refuses, was left as written and a ``COMMIT RELEASE`` lost its RELEASE with no note: each
converts as written alone (``COMMIT; BEGIN``, the RELEASE note). One in a body is left as
written, a ROLLBACK's chain and MySQL's RELEASE too (sqlglot wrote neither, so both were
dropped with no note). The tests compare with the statements written alone and leave the
program's own grade out, so they hold whatever a stored program itself converts to.

A body's statements run when the program runs, in the transaction the body itself opens. Once
a body's transaction statements were no longer read as the input's, a SET TIME ZONE in a
``START TRANSACTION ... COMMIT`` in an event's or a trigger's body lost the note v0.1.600 gave
it; it gets it again, and so does one in a procedure's body, which v0.1.600 never read. A
transaction the input or another program's body opens holds none of a body's statements, and
one a body leaves open holds none after the body. A BEGIN [WORK] in a body opens none: MySQL
reads it there as a ``BEGIN ... END`` block.

From a PostgreSQL source, a CREATE PROCEDURE with a SQL-standard body (``BEGIN ATOMIC ...
END``) lost the body's first statement with no note, graded Automatic: sqlglot read ATOMIC as
a column and dropped the rest of that statement, and wrote the body ``AS BEGIN ATOMIC; ...``,
which PostgreSQL refuses. It now keeps every statement, each noted as it is elsewhere, and is
written ``BEGIN ATOMIC ... END``; a first statement the converter cannot read is a parse
error, as any later one is.
"""

from __future__ import annotations

import pytest

from dsql_migrator.core.models import Classification
from dsql_migrator.core.query_converter import (
    CODE_MYSQL_ONLY_DDL,
    CODE_MYSQL_ONLY_DML,
    CODE_SESSION_SETTING,
    CODE_TIME_ZONE,
    QueryConversionResult,
    QueryConverter,
)
from tests._rendered_query import rendered

AUTO = Classification.AUTO
MANUAL = Classification.MANUAL
_GRADES = [AUTO, MANUAL, Classification.UNSUPPORTED]


def _convert(sql: str) -> QueryConversionResult:
    return QueryConverter().convert(sql)


def _notes(result: QueryConversionResult) -> "set[tuple[str, Classification, str]]":
    return {(w.code, w.classification, w.message) for w in result.warnings}


def _assert_as_written_alone(program: str, statements: str) -> QueryConversionResult:
    """``statements`` after ``program`` convert as each converts written alone: the same SQL,
    the program's notes and the statements' own, the worse grade. What the program itself
    converts to is not these tests' (a later fix may flag it): only that the statements after
    its body are not read as its."""
    result = _convert(f"{program}; {statements}")
    before, alone = _convert(program), _convert(statements)
    assert result.converted_sql == f"{before.converted_sql}; {alone.converted_sql}"
    assert _notes(result) == _notes(before) | _notes(alone)
    worse = max(before.classification, alone.classification, key=_GRADES.index)
    assert result.classification is worse
    return result


# Stored programs sqlglot reads the statements after into.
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
    # Not on the program's own grade: only that the SET after it is not the program's.
    result = _assert_as_written_alone(program, setting)
    assert "This SET also sets" not in str(_notes(result))


def test_the_commonest_init_sql_after_a_procedure_adds_no_note() -> None:
    # Automatic written alone, and after a procedure the SET adds nothing to what the
    # procedure converts to (whatever its own grade is).
    setting = "SET NAMES utf8mb4, time_zone = '+00:00'"
    program = "CREATE PROCEDURE p() BEGIN SELECT 1; END"
    alone = _convert(setting)
    assert alone.converted_sql == "SET client_encoding = 'UTF8'; SET TIME ZONE 'UTC'"
    assert alone.classification is AUTO and alone.warnings == []
    result, before = _convert(f"{program}; {setting}"), _convert(program)
    assert result.converted_sql == f"{before.converted_sql}; {alone.converted_sql}"
    assert result.warnings == before.warnings
    assert result.classification is before.classification


def test_a_single_set_after_a_procedure_is_not_read_as_the_procedures_variable() -> None:
    # Written alone, SET a = 1 is flagged: a is no Aurora DSQL parameter.
    assert _convert("SET a = 1").classification is MANUAL
    result = _assert_as_written_alone("CREATE PROCEDURE p() BEGIN SELECT 1; END", "SET a = 1")
    assert result.classification is MANUAL


def test_a_set_in_the_body_is_left_and_the_same_set_after_it_is_split() -> None:
    setting = "SET NAMES utf8mb4, time_zone = '+00:00'"
    result = _convert(f"CREATE PROCEDURE p() BEGIN {setting}; END; {setting}")
    assert result.converted_sql == (
        f"CREATE PROCEDURE p() AS BEGIN {setting}; END; "
        "SET client_encoding = 'UTF8'; SET TIME ZONE 'UTC'"
    )
    # The body's SET keeps its notes: the statement to run for each setting.
    assert result.classification is MANUAL
    messages = sorted(w.message for w in result.warnings if "This SET also sets" in w.message)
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


def test_a_set_a_procedure_whose_end_is_not_known_reads_in_is_left_as_written() -> None:
    # The converter cannot tell where the body ends, so the statements sqlglot reads into the
    # procedure stay the procedure's, as before v0.1.601.
    setting = "SET search_path = public, application_name = 'x'"
    result = _convert(f"CREATE PROCEDURE p() BEGIN SELECT 1; END WHILE; {setting}")
    assert result.converted_sql.endswith(f"; {setting}")
    messages = [w.message for w in result.warnings if w.code == CODE_SESSION_SETTING]
    assert any(m.startswith("This SET also sets application_name. ") for m in messages)
    assert any(m.startswith("This SET also sets search_path. ") for m in messages)


# A trigger or event whose body's end the converter cannot tell: sqlglot reads the statements
# after its first as statements of their own, and they convert as written alone, as before
# v0.1.601 (each note kept: a SET TIME ZONE in a transaction, an unknown name, RELEASE).
_UNREAD_COMMAND_PROGRAMS = [
    "CREATE TRIGGER tr BEFORE INSERT ON t FOR EACH ROW BEGIN SET NEW.a = 1; END WHILE",
    "CREATE EVENT e ON SCHEDULE EVERY 1 DAY DO BEGIN SELECT 1; END WHILE",
]


@pytest.mark.parametrize("program", _UNREAD_COMMAND_PROGRAMS)
@pytest.mark.parametrize(
    "statements",
    [
        "START TRANSACTION; SET time_zone = '+00:00'; COMMIT",
        "START TRANSACTION; SET NAMES utf8mb4, time_zone = '+00:00'; COMMIT",
        "COMMIT AND CHAIN",
        "ROLLBACK AND CHAIN",
        "COMMIT RELEASE",
        "COMMIT AND CHAIN; SET time_zone = '+00:00'; COMMIT",
        "SET wait_timeout = 28800",
        "SET NAMES utf8mb4, wait_timeout = 1",
        "SET search_path = public, application_name = 'x'",
    ],
)
def test_statements_a_trigger_whose_end_is_not_known_does_not_read_in_convert_as_alone(
    program: str, statements: str
) -> None:
    alone = _convert(statements)
    result = _assert_as_written_alone(program, statements)
    assert _notes(alone) <= _notes(result)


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
    assert CODE_SESSION_SETTING not in {w.code for w in result.warnings}


# -- A transaction after a body ---------------------------------------------------------------
# The statements sqlglot reads into a procedure after its END run in the transaction a BEGIN
# there opens: a SET TIME ZONE in it keeps its note, as written alone (Aurora DSQL undoes a SET
# made in a transaction that rolls back or fails with 40001; MySQL keeps the zone).
_IN_TRANSACTION = [
    "START TRANSACTION; SET NAMES utf8mb4, time_zone = '+00:00'; COMMIT",
    "BEGIN; SET NAMES utf8mb4, time_zone = '+00:00'; COMMIT",
    "START TRANSACTION; SET time_zone = '+00:00'; COMMIT",
    # The ROLLBACK ends it: the second SET is outside, with no note.
    "START TRANSACTION; SET time_zone = '+00:00'; ROLLBACK; SET time_zone = '+09:00'",
]


@pytest.mark.parametrize("program", _PROGRAMS)
@pytest.mark.parametrize("statements", _IN_TRANSACTION)
def test_a_time_zone_set_in_a_transaction_after_a_body_keeps_its_note(
    program: str, statements: str
) -> None:
    alone = _convert(statements)
    assert alone.classification is MANUAL
    assert any(
        w.code == CODE_TIME_ZONE and "is written inside a transaction" in w.message
        for w in alone.warnings
    )
    result = _assert_as_written_alone(program, statements)
    assert result.classification is MANUAL


def test_a_transaction_the_body_opens_holds_no_statement_after_the_body() -> None:
    # Guard: the body's START TRANSACTION runs when the procedure is called, not before the SET.
    _assert_as_written_alone(
        "CREATE PROCEDURE p() BEGIN SELECT 1; START TRANSACTION; SELECT 2; END",
        "SET NAMES utf8mb4, time_zone = '+00:00'",
    )


# -- A chained COMMIT / ROLLBACK after a body -------------------------------------------------
# Aurora DSQL refuses AND CHAIN (0A000): after a body, as written alone, it is COMMIT; BEGIN,
# and MySQL's RELEASE is left out with its note (it was left out with none).
@pytest.mark.parametrize("program", _PROGRAMS)
@pytest.mark.parametrize(
    "statements",
    [
        "COMMIT AND CHAIN",
        "ROLLBACK AND CHAIN",
        "COMMIT RELEASE",
        # The new BEGIN opens the transaction the SET is in.
        "COMMIT AND CHAIN; SET time_zone = '+00:00'; COMMIT",
        # And moves the IGNORE after it.
        "COMMIT AND CHAIN; UPDATE IGNORE t SET a = 1",
        "COMMIT AND CHAIN; SET NAMES utf8mb4, time_zone = '+00:00'; DELETE IGNORE FROM t",
    ],
)
def test_a_chained_commit_after_a_body_converts_as_written_alone(
    program: str, statements: str
) -> None:
    _assert_as_written_alone(program, statements)


_BODY_HEADS = [
    "CREATE PROCEDURE p() BEGIN SELECT 1",
    "CREATE TRIGGER tr BEFORE INSERT ON t FOR EACH ROW BEGIN SET NEW.a = 1",
    "CREATE EVENT e ON SCHEDULE EVERY 1 DAY DO BEGIN SELECT 1",
]


@pytest.mark.parametrize("head", _BODY_HEADS)
@pytest.mark.parametrize(
    "ending",
    [
        "COMMIT AND CHAIN",
        # sqlglot writes neither a ROLLBACK's chain nor MySQL's RELEASE: both were dropped with
        # no note (a trigger's or an event's ROLLBACK AND CHAIN was ROLLBACK; BEGIN before).
        "ROLLBACK AND CHAIN",
        "COMMIT RELEASE",
        "ROLLBACK RELEASE",
    ],
)
def test_a_commit_or_rollback_in_a_body_is_left_as_written(head: str, ending: str) -> None:
    # The program's: it runs when the program runs.
    result = _convert(f"{head}; {ending}; END")
    assert result.converted_sql.endswith(f"; {ending}; END")
    # As written: not the note that says RELEASE was left out.
    assert "CONNECTION_RELEASE" not in {w.code for w in result.warnings}


@pytest.mark.parametrize(
    ("ending", "written"),
    [
        ("ROLLBACK /* undo */ AND CHAIN", "/* undo */ ROLLBACK AND CHAIN"),
        ("COMMIT /* x */ RELEASE", "/* x */ COMMIT RELEASE"),
        # A COMMIT's chain sqlglot writes itself: as before.
        ("COMMIT AND CHAIN /* a */", "COMMIT AND CHAIN /* a */"),
    ],
)
def test_a_comment_on_a_commit_left_as_written_in_a_body_stays(ending: str, written: str) -> None:
    result = _convert(f"CREATE PROCEDURE p() BEGIN SELECT 1; {ending}; END")
    assert result.converted_sql == f"CREATE PROCEDURE p() AS BEGIN SELECT 1; {written}; END"


# -- A transaction in a body ------------------------------------------------------------------
# A SET TIME ZONE in a transaction its own body opens keeps the note it gets written alone:
# Aurora DSQL undoes it if the transaction rolls back or fails with 40001. Not one in a
# transaction the input or another program's body opens, nor one after the transaction ends.
_ZONE_IN_TRANSACTION = "START TRANSACTION; SET time_zone = '+00:00'; COMMIT"
# The bodies of later programs, so an input defines each name once.
_LATER_HEADS = [
    "CREATE PROCEDURE q() BEGIN SELECT 2",
    "CREATE TRIGGER tr2 BEFORE INSERT ON t FOR EACH ROW BEGIN SET NEW.a = 2",
    "CREATE EVENT f ON SCHEDULE EVERY 1 DAY DO BEGIN SELECT 2",
]


def _transaction_notes(result: QueryConversionResult) -> "set[tuple[str, Classification, str]]":
    return {
        note
        for note in _notes(result)
        if note[0] == CODE_TIME_ZONE and "is written inside a transaction" in note[2]
    }


_IN_TRANSACTION_NOTE = _transaction_notes(_convert(_ZONE_IN_TRANSACTION))


def test_the_events_body_from_the_report_has_its_notes_of_v0_1_600_again() -> None:
    result = _convert(
        "CREATE EVENT e ON SCHEDULE EVERY 1 DAY DO BEGIN SELECT 1; START TRANSACTION; "
        "SET time_zone = '+00:00'; COMMIT; END"
    )
    assert [w.code for w in result.warnings] == [CODE_TIME_ZONE, CODE_MYSQL_ONLY_DDL]
    assert _IN_TRANSACTION_NOTE and _transaction_notes(result) == _IN_TRANSACTION_NOTE


@pytest.mark.parametrize("head", _BODY_HEADS)
@pytest.mark.parametrize(
    "statements",
    [
        _ZONE_IN_TRANSACTION,
        "START TRANSACTION READ WRITE; SET time_zone = '+00:00'; COMMIT",
        # A ROLLBACK TO a savepoint does not end it; a chained COMMIT or ROLLBACK, left as
        # written in a body, starts the next.
        "START TRANSACTION; SAVEPOINT s; ROLLBACK TO SAVEPOINT s; SET time_zone = '+00:00'; "
        "COMMIT",
        "START TRANSACTION; SELECT 2; COMMIT AND CHAIN; SET time_zone = '+00:00'; COMMIT",
        "START TRANSACTION; SELECT 2; ROLLBACK AND CHAIN; SET time_zone = '+00:00'; COMMIT",
    ],
)
def test_a_time_zone_set_in_a_transaction_its_body_opens_keeps_its_note(
    head: str, statements: str
) -> None:
    result = _convert(f"{head}; {statements}; END")
    assert "SET TIME ZONE 'UTC'" in result.converted_sql
    assert _transaction_notes(result) == _IN_TRANSACTION_NOTE
    assert result.classification is MANUAL


@pytest.mark.parametrize("head", _BODY_HEADS)
@pytest.mark.parametrize(
    "statements",
    [
        "SET time_zone = '+00:00'",
        "START TRANSACTION; SELECT 2; COMMIT; SET time_zone = '+00:00'",
        "START TRANSACTION; SELECT 2; ROLLBACK; SET time_zone = '+00:00'",
        # MySQL's RELEASE ends it too (the statement is left as written in a body).
        "START TRANSACTION; SELECT 2; COMMIT RELEASE; SET time_zone = '+00:00'",
        "START TRANSACTION; SELECT 2; ROLLBACK RELEASE; SET time_zone = '+00:00'",
        # MySQL reads a BEGIN [WORK] in a stored program as a BEGIN ... END block's, never as a
        # transaction's (v0.1.600 noted these in an event's or a trigger's body).
        "BEGIN WORK; SET time_zone = '+00:00'; COMMIT; END",
        "BEGIN; SET time_zone = '+00:00'; END",
    ],
)
def test_a_time_zone_set_in_a_body_outside_a_transaction_it_opens_has_no_such_note(
    head: str, statements: str
) -> None:
    result = _convert(f"{head}; {statements}; END")
    assert "SET TIME ZONE 'UTC'" in result.converted_sql
    assert not _transaction_notes(result)


@pytest.mark.parametrize(
    "sql",
    [
        # The body's own BEGIN, the SET its first statement (an event's or a trigger's is in
        # the command sqlglot keeps as written).
        "CREATE PROCEDURE p() BEGIN SET time_zone = '+00:00'; END",
        "CREATE EVENT e ON SCHEDULE EVERY 1 DAY DO BEGIN SET time_zone = '+00:00'; SELECT 1; END",
        "CREATE TRIGGER tr BEFORE INSERT ON t FOR EACH ROW BEGIN SET time_zone = '+00:00'; "
        "SET NEW.a = 1; END",
        # A BEGIN WORK that leaves the procedure's end unknown is the procedure's, a block's.
        "CREATE PROCEDURE p() BEGIN SELECT 1; BEGIN WORK; SET time_zone = '+00:00'; COMMIT; END",
    ],
)
def test_a_bodys_own_begin_opens_no_transaction(sql: str) -> None:
    assert not _transaction_notes(_convert(sql))


def test_a_program_after_one_whose_end_is_not_known_has_a_transaction_of_its_own() -> None:
    # Where p's body ends is not known, but q's CREATE starts a body of its own: the
    # transaction p's statements open holds none of q's.
    first = "CREATE PROCEDURE p() BEGIN SELECT 1; START TRANSACTION; END WHILE"
    later = "CREATE PROCEDURE q() BEGIN SELECT 2"
    assert not _transaction_notes(_convert(f"{first}; {later}; SET time_zone = '+00:00'; END"))
    result = _convert(f"{first}; {later}; {_ZONE_IN_TRANSACTION}; END")
    assert _transaction_notes(result) == _IN_TRANSACTION_NOTE


def test_fact_sqlglot_reads_no_bodys_own_begin_as_a_transaction() -> None:
    # A procedure's is the CREATE's (its body a block), an event's or a trigger's part of the
    # command sqlglot keeps as written: none is a BEGIN statement a body's transaction starts at.
    import sqlglot
    from sqlglot import exp

    from dsql_migrator.core import query_converter as qc

    for head in _BODY_HEADS:
        sql = f"{head}; SET time_zone = '+00:00'; END"
        tree = sqlglot.parse_one(sql, read=qc._MySqlQueryDialect)
        assert not list(tree.find_all(exp.Transaction)), head


@pytest.mark.parametrize("opened", _BODY_HEADS)
@pytest.mark.parametrize("later", _LATER_HEADS)
def test_a_transaction_a_body_leaves_open_holds_no_later_programs_statement(
    opened: str, later: str
) -> None:
    first = f"{opened}; START TRANSACTION; END"
    # v0.1.600 noted this SET in an event's or a trigger's body.
    assert not _transaction_notes(_convert(f"{first}; {later}; SET time_zone = '+00:00'; END"))
    # The later body's own transaction holds it.
    result = _convert(f"{first}; {later}; {_ZONE_IN_TRANSACTION}; END")
    assert _transaction_notes(result) == _IN_TRANSACTION_NOTE


@pytest.mark.parametrize("opened", _BODY_HEADS)
def test_a_transaction_a_body_leaves_open_holds_no_statement_after_the_body(opened: str) -> None:
    first = f"{opened}; START TRANSACTION; END"
    assert not _transaction_notes(_convert(f"{first}; SET time_zone = '+00:00'"))
    # The input's own transaction does.
    assert _transaction_notes(_convert(f"{first}; {_ZONE_IN_TRANSACTION}")) == _IN_TRANSACTION_NOTE


@pytest.mark.parametrize("head", _BODY_HEADS)
def test_the_inputs_transaction_holds_no_bodys_statement(head: str) -> None:
    # v0.1.600 noted the body's SET of an event or a trigger here.
    program = f"{head}; SET time_zone = '+00:00'; END"
    assert not _transaction_notes(_convert(f"START TRANSACTION; {program}; COMMIT"))
    # A body's COMMIT does not end the input's: the SET after the program is in it.
    result = _convert(f"START TRANSACTION; {head}; COMMIT; END; SET time_zone = '+00:00'; COMMIT")
    assert _transaction_notes(result) == _IN_TRANSACTION_NOTE


def test_each_block_is_rebuilt_once_however_many_statements_it_splits(monkeypatch) -> None:
    # A block rebuilt per split was quadratic in a long pasted script (each rebuild re-parents
    # every statement of the block).
    import sqlglot
    from sqlglot import exp

    from dsql_migrator.core import query_converter as qc

    n = 200
    tree = sqlglot.parse_one(
        "; ".join(f"SELECT {i}; SET NAMES utf8mb4, time_zone = '+00:00'" for i in range(n)),
        read=qc._MySqlQueryDialect,
    )
    chained = sqlglot.parse_one(
        "; ".join(f"SELECT {i}; COMMIT AND CHAIN" for i in range(n)), read=qc._MySqlQueryDialect
    )
    rebuilt: list[int] = []
    original = exp.Block.set

    def counting(self, arg_key, *args, **kwargs):
        if arg_key == "expressions":
            rebuilt.append(id(self))
        return original(self, arg_key, *args, **kwargs)

    monkeypatch.setattr(exp.Block, "set", counting)
    tree, split = qc._split_settings(tree)
    assert len(split) == n and len(tree.expressions) == 3 * n
    assert len(rebuilt) <= 1
    rebuilt.clear()
    chained, _notes_, added = qc._rewrite_transaction_chains(chained)
    assert len(added) == n and len(chained.expressions) == 3 * n
    assert len(rebuilt) <= 1


# -- The manual (9.1) -----------------------------------------------------------------------

_BODY_SENTENCE = {
    "en": "In a stored program's body it stays as one statement, flagged with the statement to run "
    "for each setting.",
    "ko": "저장 프로그램 본문 안에서는 나누지 않고 SQL 문 하나로 두며, 검토 대상입니다. 설정마다 실행할 SQL 문은 "
    "노트가 알려 줍니다.",
    "ja": "ストアドプログラムの本体にある場合は、1 つの文のまま残って要確認になり、設定ごとに実行する文が"
    "注記に示されます。",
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


_ENDING_BODY_SENTENCE = {
    "en": "A `COMMIT`, `ROLLBACK`, `SET` or `CREATE INDEX` in a stored program's body is left as written.",
    "ko": "저장 프로그램 본문 안의 `COMMIT`, `ROLLBACK`, `SET`, `CREATE INDEX`는 쓴 그대로 둡니다.",
    "ja": "ストアドプログラムの本体にある `COMMIT`、`ROLLBACK`、`SET`、`CREATE INDEX` は、書かれたまま残ります。",
}
# The transactions section's last bullet: the one on RELEASE.
_RELEASE_SENTENCE = {
    "en": "MySQL's `RELEASE`, which also closes the connection, is left out and flagged.",
    "ko": "MySQL의 `RELEASE`는 연결까지 닫습니다. 이 부분은 빼며, 검토 대상입니다.",
    "ja": "MySQL の `RELEASE` は接続も閉じる指定です。これは削除され、要確認になります。",
}


@pytest.mark.parametrize("lang", ["en", "ko", "ja"])
def test_9_1_says_a_commit_or_rollback_in_a_body_is_left_as_written(lang: str) -> None:
    from tests.test_g25_docs import _flat, _has, _page

    text = _page(lang, "09-query-validation.md")
    section = text.split(_flat(lang, "## 9.1"), 1)[1].split(_flat(lang, "## 9.2"), 1)[0]
    assert _has(lang, section, _ENDING_BODY_SENTENCE[lang]), lang
    # The bullet on RELEASE is a line of its own.
    assert _has(lang, section, _RELEASE_SENTENCE[lang]), lang


def test_fact_the_ending_sentence_holds_for_each_stored_program_sqlglot_reads() -> None:
    # Neither COMMIT; BEGIN nor the RELEASE note: the body as the source wrote it.
    for head in _BODY_HEADS:
        for ending in ("COMMIT AND CHAIN", "ROLLBACK AND CHAIN", "COMMIT RELEASE"):
            result = _convert(f"{head}; {ending}; END")
            assert result.converted_sql.endswith(f"; {ending}; END"), (head, ending)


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


# -- PostgreSQL: a CREATE PROCEDURE's BEGIN ATOMIC body keeps its first statement -------------
#
# sqlglot read the ATOMIC of a SQL-standard body as a column and dropped the rest of the body's
# first statement with no note, and wrote the body "AS BEGIN ATOMIC; ...", which PostgreSQL
# refuses: PostgreSQL's manual's own example lost its first INSERT, graded Automatic. (sqlglot
# reads a CREATE FUNCTION with such a body as a command, its text kept as written.)


def _pg(sql: str, *, pretty: bool = False) -> QueryConversionResult:
    from dsql_migrator.core.models import SourceType

    return QueryConverter(source_type=SourceType.POSTGRES).convert(sql, pretty=pretty)


@pytest.mark.parametrize(
    ("sql", "converted"),
    [
        # PostgreSQL's manual's example: was "... LANGUAGE SQL AS BEGIN ATOMIC; INSERT INTO
        # tbl VALUES (b); END".
        (
            "CREATE PROCEDURE insert_data(a integer, b integer) LANGUAGE SQL BEGIN ATOMIC "
            "INSERT INTO tbl VALUES (a); INSERT INTO tbl VALUES (b); END",
            "CREATE PROCEDURE insert_data(a INT, b INT) LANGUAGE SQL BEGIN ATOMIC "
            "INSERT INTO tbl VALUES (a); INSERT INTO tbl VALUES (b); END",
        ),
        # Was "AS BEGIN ATOMIC AS UPDATE; DELETE FROM t; END": the UPDATE read as an alias.
        (
            "CREATE OR REPLACE PROCEDURE p() LANGUAGE sql BEGIN ATOMIC UPDATE t SET a = 1; "
            "DELETE FROM t; END",
            "CREATE OR REPLACE PROCEDURE p() LANGUAGE sql BEGIN ATOMIC UPDATE t SET a = 1; "
            "DELETE FROM t; END",
        ),
        # A body of one statement, and of none (was "AS BEGIN ATOMIC AS END").
        (
            "CREATE PROCEDURE p() LANGUAGE sql BEGIN ATOMIC INSERT INTO t VALUES (1); END",
            "CREATE PROCEDURE p() LANGUAGE sql BEGIN ATOMIC INSERT INTO t VALUES (1); END",
        ),
        (
            "CREATE PROCEDURE p() LANGUAGE sql BEGIN ATOMIC END",
            "CREATE PROCEDURE p() LANGUAGE sql BEGIN ATOMIC END",
        ),
        # Was "AS BEGIN ATOMIC(SELECT 1)", a call of a function named atomic.
        (
            "CREATE PROCEDURE p() LANGUAGE sql BEGIN ATOMIC (SELECT 1); END",
            "CREATE PROCEDURE p() LANGUAGE sql BEGIN ATOMIC (SELECT 1); END",
        ),
        # Was "AS BEGIN ATOMIC AS CALL; CALL r(); END": the first CALL read as an alias.
        (
            "CREATE PROCEDURE p() LANGUAGE sql BEGIN ATOMIC CALL q(1, 'a'); CALL r(); END",
            "CREATE PROCEDURE p() LANGUAGE sql BEGIN ATOMIC CALL q(1, 'a'); CALL r(); END",
        ),
        # A comment after ATOMIC stays (it went with the column sqlglot read).
        (
            "CREATE PROCEDURE p() LANGUAGE sql BEGIN ATOMIC /* first */ INSERT INTO t VALUES (1); "
            "END",
            "CREATE PROCEDURE p() LANGUAGE sql BEGIN ATOMIC /* first */ INSERT INTO t VALUES (1); "
            "END",
        ),
        # No LANGUAGE, and a parameter mode.
        (
            "CREATE PROCEDURE p(INOUT a integer) BEGIN ATOMIC SELECT 1; END",
            "CREATE PROCEDURE p(INOUT a INT) BEGIN ATOMIC SELECT 1; END",
        ),
    ],
)
def test_a_procedures_begin_atomic_body_keeps_every_statement(sql: str, converted: str) -> None:
    result = _pg(sql)
    assert result.converted_sql == sql and rendered(sql) == converted
    assert result.classification is AUTO and result.warnings == []
    # Still a CREATE, dry-run by Test on target.
    assert result.statement_kind.value == "DDL"


def test_the_statements_after_a_procedures_body_still_convert() -> None:
    program = "CREATE PROCEDURE p() LANGUAGE sql BEGIN ATOMIC INSERT INTO t VALUES (1); END"
    result = _pg(f"SELECT 0; {program}; CREATE INDEX ix ON t (a DESC)")
    assert result.converted_sql == f"SELECT 0; {program}; CREATE INDEX ASYNC ix ON t(a)"
    assert [w.code for w in result.warnings] == ["INDEX_ASYNC"]


def test_the_first_statement_of_a_procedures_body_gets_its_notes() -> None:
    # A MERGE, which Aurora DSQL refuses: the one after the first was noted, the first was cut.
    merge = "MERGE INTO t USING s ON t.id = s.id WHEN MATCHED THEN DELETE"
    for body in (f"{merge}; SELECT 1", f"SELECT 1; {merge}"):
        result = _pg(f"CREATE PROCEDURE p() LANGUAGE sql BEGIN ATOMIC {body}; END")
        assert merge in result.converted_sql, body
        assert result.classification is MANUAL, body
        assert [w.code for w in result.warnings] == ["MERGE"], body


def test_a_first_statement_the_converter_cannot_read_is_never_cut() -> None:
    # As the statements after it: a parse error, the procedure left as written (Manual).
    for body in ("SELECT 1 2", "SELECT 0; SELECT 1 2"):
        result = _pg(f"CREATE PROCEDURE p() LANGUAGE sql BEGIN ATOMIC {body}; END")
        assert result.converted_sql is None, body
        assert result.classification is MANUAL, body
        assert [w.code for w in result.warnings] == ["PARSE_ERROR"], body


def test_a_pretty_procedure_body_keeps_every_statement() -> None:
    written = rendered(
        "CREATE PROCEDURE p() LANGUAGE sql BEGIN ATOMIC INSERT INTO t VALUES (1); "
        "INSERT INTO t VALUES (2); END",
        pretty=True,
    )
    assert written == (
        "CREATE PROCEDURE p()\nLANGUAGE sql BEGIN ATOMIC\nINSERT INTO t\nVALUES\n  (1); "
        "INSERT INTO t\nVALUES\n  (2); END"
    )
