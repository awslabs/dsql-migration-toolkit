# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Stored programs in the Query Converter.

* A MySQL procedure or function is Review needed: its converted text is still MySQL's
  procedural SQL, which Aurora DSQL does not run. MySQL's DROP TRIGGER, which names no table, is
  Review needed too.
* A statement of MySQL's procedural SQL in a body (DECLARE, IF, WHILE, a label, LEAVE, ...) is
  kept as written: it was dropped or garbled.
* START TRANSACTION as a body's first statement opens a transaction for the SET after it.
* A PostgreSQL function, procedure or trigger is copied as written, and a kind Aurora DSQL has
  none of is Review needed.
"""

from __future__ import annotations

import re

import pytest

from dsql_migrator.core.assessor import (
    routine_finding_texts,
    truncate_trigger_finding_texts,
    unsupported_routine_finding_texts,
)
from dsql_migrator.core.models import Classification, SourceType
from dsql_migrator.core.query_converter import (
    CODE_MYSQL_ONLY_DDL,
    CODE_PARSE_ERROR,
    CODE_SESSION_SETTING,
    CODE_STORED_PROGRAM,
    CODE_TIME_ZONE,
    QueryConverter,
    StatementKind,
)

AUTO, MANUAL = Classification.AUTO, Classification.MANUAL


def _mysql(sql: str):
    return QueryConverter().convert(sql)


def _pg(sql: str, *, pretty: bool = False):
    return QueryConverter(source_type=SourceType.POSTGRES).convert(sql, pretty=pretty)


def _codes(result) -> list[str]:
    return [w.code for w in result.warnings]


def _note(result, code: str = CODE_STORED_PROGRAM) -> str:
    (note,) = [w.message for w in result.warnings if w.code == code]
    return note


# -- 1. A MySQL procedure or function is Review needed ----------------------------------------


@pytest.mark.parametrize(
    ("sql", "noun"),
    [
        ("CREATE PROCEDURE p() BEGIN SELECT 1; END", "stored procedure"),
        ("CREATE PROCEDURE p() INSERT INTO t VALUES (1)", "stored procedure"),
        ("CREATE PROCEDURE IF NOT EXISTS p() COMMENT 'x' BEGIN SELECT 1; END", "stored procedure"),
        ("CREATE DEFINER=`root`@`%` PROCEDURE p() BEGIN SELECT 1; END", "stored procedure"),
        ("CREATE DEFINER=root@localhost PROCEDURE p() BEGIN SELECT 1; END", "stored procedure"),
        ("CREATE DEFINER=CURRENT_USER() FUNCTION f() RETURNS INT RETURN 1", "function"),
        ("CREATE FUNCTION f(x INT) RETURNS INT DETERMINISTIC RETURN x + 1", "function"),
        ("CREATE FUNCTION f(x INT) RETURNS INT BEGIN RETURN x + 1; END", "function"),
        ("CREATE FUNCTION f() RETURNS INT BEGIN DECLARE v INT DEFAULT 0; RETURN v; END", "function"),
    ],
)
def test_a_mysql_routine_is_review_needed_with_evaluations_advice(sql: str, noun: str) -> None:
    result = _mysql(sql)
    assert result.classification is MANUAL
    assert result.converted_sql
    note = _note(result)
    assert note.startswith(f"Aurora DSQL does not run a MySQL {noun}: ")
    assert routine_finding_texts(noun, is_postgres=False)[1] in note
    assert note.endswith("convert each one on its own here.")
    # In place of the generic note on a statement read only as written.
    assert not any("could not read" in w.message for w in result.warnings)


def test_each_kind_of_routine_gets_one_note_and_its_neighbours_convert_as_alone() -> None:
    query = "SELECT IFNULL(a, 1) FROM t"
    result = _mysql(
        f"{query}; CREATE PROCEDURE p() BEGIN SELECT 1; END; CREATE PROCEDURE q() SELECT 2; "
        f"CREATE FUNCTION f() RETURNS INT RETURN 1; {query}"
    )
    assert _codes(result) == [CODE_STORED_PROGRAM, CODE_STORED_PROGRAM]
    alone = _mysql(query).converted_sql
    assert result.converted_sql.startswith(f"{alone}; CREATE PROCEDURE p()")
    assert result.converted_sql.endswith(f"; {alone}")


@pytest.mark.parametrize(
    "sql",
    [
        # A name, not what the statement defines.
        "CREATE DATABASE function",
        "CREATE SCHEMA function; SELECT 1",
        "CREATE TABLE trigger_log (procedure_name INT, `function` INT)",
        "CREATE INDEX `procedure` ON t (a)",
    ],
)
def test_a_name_procedure_or_function_defines_no_routine(sql: str) -> None:
    result = _mysql(sql)
    assert result.classification is AUTO
    assert CODE_STORED_PROGRAM not in _codes(result)


@pytest.mark.parametrize(
    "sql",
    [
        "CREATE USER function",
        "CREATE SERVER function FOREIGN DATA WRAPPER mysql OPTIONS (USER 'a')",
        # A C library's function, with no MySQL body.
        "CREATE AGGREGATE FUNCTION f RETURNS STRING SONAME 'udf.so'",
        "CREATE TRIGGER tr BEFORE INSERT ON t FOR EACH ROW SET NEW.a = 1",
        "CREATE EVENT e ON SCHEDULE EVERY 1 DAY DO DELETE FROM t",
    ],
)
def test_another_mysql_only_create_keeps_its_one_note(sql: str) -> None:
    assert _codes(_mysql(sql)) == [CODE_MYSQL_ONLY_DDL]


def test_a_loadable_function_is_not_said_to_be_procedural_sql() -> None:
    result = _mysql("CREATE FUNCTION f RETURNS STRING SONAME 'udf.so'")
    assert result.classification is MANUAL
    assert CODE_STORED_PROGRAM not in _codes(result)


def test_a_routine_the_converter_cannot_read_gets_the_note_too() -> None:
    result = _mysql("CREATE PROCEDURE p(OUT total INT) BEGIN SELECT COUNT(*) INTO total FROM t; END")
    assert result.converted_sql is None
    assert _codes(result) == [CODE_PARSE_ERROR, CODE_STORED_PROGRAM]


@pytest.mark.parametrize("sql", ["DROP TRIGGER tr", "DROP TRIGGER IF EXISTS shop.tr"])
def test_a_mysql_drop_trigger_says_aurora_dsql_needs_the_table(sql: str) -> None:
    result = _mysql(sql)
    assert result.converted_sql == sql
    assert result.classification is MANUAL
    assert "write DROP TRIGGER <trigger> ON <table>" in _note(result, CODE_MYSQL_ONLY_DDL)


@pytest.mark.parametrize("sql", ["DROP PROCEDURE p", "DROP FUNCTION IF EXISTS f", "DROP TABLE t"])
def test_another_mysql_drop_is_unchanged(sql: str) -> None:
    result = _mysql(sql)
    assert (result.converted_sql, result.classification) == (sql, AUTO)


def test_a_postgresql_drop_trigger_is_unchanged() -> None:
    result = _pg("DROP TRIGGER tr ON t")
    assert (result.converted_sql, result.classification) == ("DROP TRIGGER tr ON t", AUTO)


# -- 2. A body's procedural statements are kept -------------------------------------------------


_BODIES = [
    "lbl: BEGIN SELECT 1; LEAVE lbl; END lbl",
    "`l b`: BEGIN SELECT 1; END `l b`",
    "BEGIN lbl: LOOP ITERATE lbl; END LOOP lbl; END",
    "BEGIN lbl: REPEAT SET x = 1; UNTIL x END REPEAT lbl; END",
    "BEGIN BEGIN SELECT 1; END; END",
    "BEGIN SELECT 1; BEGIN SELECT 2; END; END",
    "BEGIN WHILE x DO UPDATE t SET a=1; END WHILE; SELECT 1; END",
    "WHILE x DO UPDATE t SET a=1; END WHILE",
    "BEGIN LOOP UPDATE t SET a=1; END LOOP; END",
    "BEGIN DECLARE x INT DEFAULT 0; DECLARE CONTINUE HANDLER FOR NOT FOUND SET done=1; SELECT 1; END",
    "BEGIN IF x THEN UPDATE t SET a=1; END IF; SELECT 1; END",
    "BEGIN IF (x > 0) THEN SELECT 1; ELSEIF (y) THEN SELECT 2; ELSE SELECT 3; SELECT 4; END IF; SELECT 5; END",
    # An ELSE's block of one statement: its END was written as the name "end".
    "BEGIN IF x THEN SELECT 1; ELSE BEGIN SELECT 2; END; END IF; SELECT 3; END",
    "BEGIN CASE x WHEN 1 THEN SELECT 1; ELSE BEGIN SELECT 2; END; END CASE; END",
    "BEGIN IF x THEN SELECT 1; ELSE BEGIN SELECT 2; SELECT 3; END; END IF; END",
    "BEGIN CASE x WHEN 1 THEN SELECT 1; WHEN 2 THEN SELECT 2; ELSE SELECT 3; END CASE; SELECT 4; END",
    "BEGIN SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT='x'; END",
    "BEGIN GET DIAGNOSTICS n = ROW_COUNT; OPEN c; FETCH c INTO x; CLOSE c; END",
]


@pytest.mark.parametrize("body", _BODIES)
@pytest.mark.parametrize(
    ("head", "written"),
    [
        ("CREATE PROCEDURE p()", "CREATE PROCEDURE p() AS"),
        ("CREATE TRIGGER tr BEFORE INSERT ON t FOR EACH ROW",) * 2,
    ],
    ids=["procedure", "trigger"],
)
def test_a_body_keeps_every_statement(head: str, written: str, body: str) -> None:
    result = _mysql(f"{head} {body}; SELECT IFNULL(a, 1) FROM t")
    assert result.converted_sql == (
        f"{written} {body}; SELECT COALESCE(a, 1) FROM t"
    )
    assert result.classification is MANUAL
    assert "MIXED_CASE_NAME" not in _codes(result)


def test_an_empty_body_ends_in_end() -> None:
    result = _mysql("CREATE PROCEDURE p() BEGIN END")
    assert result.converted_sql == "CREATE PROCEDURE p() AS BEGIN END"
    assert _codes(result) == [CODE_STORED_PROGRAM]


@pytest.mark.parametrize(
    ("clauses", "written"),
    [
        ("NOT DETERMINISTIC", "VOLATILE"),
        ("NOT DETERMINISTIC CONTAINS SQL SQL SECURITY DEFINER", "VOLATILE CONTAINS SQL SQL SECURITY DEFINER"),
        ("LANGUAGE SQL NOT DETERMINISTIC READS SQL DATA", "LANGUAGE SQL VOLATILE READS SQL DATA"),
        ("DETERMINISTIC", "IMMUTABLE"),
    ],
)
@pytest.mark.parametrize("head", ["PROCEDURE p(a INT)", "FUNCTION f(a INT) RETURNS INT"])
def test_not_deterministic_is_read_in_the_header(head: str, clauses: str, written: str) -> None:
    # It was read as the body, and the body's first statement was dropped.
    result = _mysql(f"CREATE {head} {clauses} BEGIN UPDATE t SET x = 1; DELETE FROM t; END")
    assert result.converted_sql == (
        f"CREATE {head} {written} AS BEGIN UPDATE t SET x = 1; DELETE FROM t; END"
    )
    assert _codes(result) == [CODE_STORED_PROGRAM]


def test_a_functions_later_return_is_kept() -> None:
    result = _mysql("CREATE FUNCTION f(x INT) RETURNS INT BEGIN SET y = x; RETURN y; END")
    assert result.converted_sql == (
        "CREATE FUNCTION f(x INT) RETURNS INT AS BEGIN SET y = x; RETURN y; END"
    )


def test_a_comment_inside_a_kept_statement_is_written_once() -> None:
    result = _mysql("CREATE PROCEDURE p() BEGIN SELECT 1; WHILE /* c */ x DO SELECT 2; END WHILE; END")
    assert result.converted_sql.count("/* c */") == 1


@pytest.mark.parametrize(
    "sql",
    [
        # Only a body holds these: outside one each is refused as before, never passed on.
        "BEGIN SELECT 1; END",
        "lbl: BEGIN SELECT 1; END lbl",
        "BEGIN NOT ATOMIC SELECT 1; END",
        "RETURN 1",
        "CREATE TABLE t (a INT); BEGIN SELECT 1; END",
        "DECLARE x INT DEFAULT 0",
        "CREATE PROCEDURE p() BEGIN SELECT 1; END; RETURN 1",
    ],
)
def test_a_procedural_statement_outside_a_body_is_still_refused(sql: str) -> None:
    result = _mysql(sql)
    assert result.converted_sql is None
    assert CODE_PARSE_ERROR in _codes(result)


@pytest.mark.parametrize(
    ("sql", "converted"),
    [
        ("BEGIN; SELECT 1; COMMIT", "BEGIN; SELECT 1; COMMIT"),
        ("START TRANSACTION; SELECT 1; COMMIT", "BEGIN; SELECT 1; COMMIT"),
        ("BEGIN WORK; SELECT 1; COMMIT", "BEGIN; SELECT 1; COMMIT"),
        ("SELECT begin FROM t", "SELECT begin FROM t"),
        ("SELECT CASE WHEN a > 1 THEN 1 END FROM t", "SELECT CASE WHEN a > 1 THEN 1 END FROM t"),
    ],
)
def test_a_top_level_statement_is_unchanged(sql: str, converted: str) -> None:
    result = _mysql(sql)
    assert (result.converted_sql, result.classification) == (converted, AUTO)


# -- 3. START TRANSACTION first in a body --------------------------------------------------------

_ZONE = "SET time_zone = '+09:00'"
_EVENT = "CREATE EVENT e ON SCHEDULE EVERY 1 DAY DO"


@pytest.mark.parametrize(
    "sql",
    [
        f"CREATE PROCEDURE p() BEGIN START TRANSACTION; {_ZONE}; COMMIT; END",
        f"CREATE PROCEDURE p() BEGIN START TRANSACTION READ ONLY; {_ZONE}; COMMIT; END",
        f"CREATE PROCEDURE p() BEGIN START TRANSACTION WITH CONSISTENT SNAPSHOT; {_ZONE}; COMMIT; END",
        f"CREATE PROCEDURE p() lbl: BEGIN START TRANSACTION; {_ZONE}; COMMIT; END lbl",
        f"CREATE PROCEDURE p() BEGIN SELECT 1; lbl: BEGIN START TRANSACTION; {_ZONE}; COMMIT; END lbl; END",
        f"CREATE PROCEDURE p() BEGIN SELECT 1; BEGIN START TRANSACTION; {_ZONE}; COMMIT; END; END",
        f"CREATE PROCEDURE p() BEGIN IF x THEN START TRANSACTION; {_ZONE}; COMMIT; END IF; END",
        f"{_EVENT} BEGIN START TRANSACTION; {_ZONE}; COMMIT; END",
        f"{_EVENT} BEGIN SELECT 1; lbl: LOOP START TRANSACTION; {_ZONE}; COMMIT; END LOOP; END",
    ],
)
def test_a_time_zone_after_a_bodys_first_start_transaction_is_noted(sql: str) -> None:
    result = _mysql(sql)
    assert CODE_TIME_ZONE in _codes(result)
    # The transaction is still in the converted text.
    assert re.search(r"BEGIN BEGIN\b|START TRANSACTION", result.converted_sql)


@pytest.mark.parametrize(
    "sql",
    [
        f"CREATE PROCEDURE p() BEGIN START TRANSACTION; COMMIT; {_ZONE}; END",
        # A block's BEGIN opens no transaction in MySQL.
        f"CREATE PROCEDURE p() BEGIN BEGIN WORK; {_ZONE}; END; END",
        f"{_EVENT} BEGIN {_ZONE}; START TRANSACTION; COMMIT; END",
        # Another program's, or the input's own statement after it.
        f"{_EVENT} BEGIN START TRANSACTION; SELECT 1; END; {_ZONE}",
        f"CREATE PROCEDURE p() BEGIN START TRANSACTION; SELECT 1; END; CREATE PROCEDURE q() BEGIN {_ZONE}; END",
    ],
)
def test_a_time_zone_outside_that_transaction_is_not_noted(sql: str) -> None:
    assert CODE_TIME_ZONE not in _codes(_mysql(sql))


# -- 4. A PostgreSQL program is copied as written ------------------------------------------------

_BODY = "AS $$ SELECT 1 $$"
_SQL = "CREATE FUNCTION f() RETURNS int LANGUAGE sql"


@pytest.mark.parametrize(
    "sql",
    [
        f"{_SQL} SET search_path = public {_BODY}",
        f"{_SQL} SET search_path TO public, pg_temp {_BODY}",
        f"{_SQL} SET search_path FROM CURRENT {_BODY}",
        f"{_SQL} {_BODY} SET search_path = public",
        f"{_SQL} SET myapp.tenant = 'x' {_BODY}",
        f"{_SQL} SET search_path = public AS 'SELECT 1'",
        f"{_SQL} SECURITY DEFINER {_BODY}",
        f"{_SQL} RETURN 1",
        f"{_SQL} AS $a$ SELECT $$x$$::int $a$",
        "CREATE FUNCTION f(int[]) RETURNS int LANGUAGE sql RETURN 1",
        "CREATE FUNCTION language(language text) RETURNS int LANGUAGE SQL AS $$ SELECT 1 $$",
        # pg_get_functiondef()'s text.
        "CREATE OR REPLACE FUNCTION public.f(x integer)\n RETURNS integer\n LANGUAGE plpgsql\n STABLE "
        "SECURITY DEFINER\n SET search_path TO 'public'\nAS $function$ BEGIN RETURN x; END; $function$",
        "CREATE OR REPLACE PROCEDURE public.p()\n LANGUAGE plpgsql\n SECURITY DEFINER\n SET search_path "
        "TO 'public'\nAS $procedure$ BEGIN NULL; END; $procedure$",
        "CREATE PROCEDURE p() LANGUAGE sql SECURITY DEFINER BEGIN ATOMIC INSERT INTO t VALUES (1); "
        "DELETE FROM t WHERE a = 1; END",
        "CREATE PROCEDURE p() LANGUAGE sql SET search_path = public BEGIN ATOMIC INSERT INTO t "
        "VALUES (a); INSERT INTO t VALUES (2); END",
        # As before: no SET or SECURITY in the header.
        "CREATE PROCEDURE p() LANGUAGE sql BEGIN ATOMIC INSERT INTO t VALUES (1); END",
        "CREATE TRIGGER tr BEFORE UPDATE OF a ON t FOR EACH ROW WHEN (NEW.a > 1) EXECUTE FUNCTION f()",
        "CREATE CONSTRAINT TRIGGER tr AFTER INSERT ON t DEFERRABLE INITIALLY DEFERRED FOR EACH ROW "
        "EXECUTE FUNCTION f('x')",
    ],
)
def test_a_postgresql_program_is_copied_as_written(sql: str) -> None:
    for pretty in (False, True):
        result = _pg(sql, pretty=pretty)
        assert " ".join(result.converted_sql.split()) == " ".join(sql.split())
        assert result.classification is AUTO
    assert _pg(sql).converted_sql == sql
    # One definition is one DDL statement, which Test on target can check.
    assert result.statement_kind is StatementKind.DDL


def test_execute_procedure_is_written_execute_function() -> None:
    result = _pg("CREATE TRIGGER tr AFTER INSERT ON t FOR EACH ROW EXECUTE PROCEDURE f('PROCEDURE')")
    assert result.converted_sql == (
        "CREATE TRIGGER tr AFTER INSERT ON t FOR EACH ROW EXECUTE FUNCTION f('PROCEDURE')"
    )


@pytest.mark.parametrize(
    "sql",
    [
        f"-- c\n{_SQL} {_BODY}",
        f"{_SQL.replace('CREATE', 'CREATE /* c */')} {_BODY}",
        f"{_SQL} /* c */ {_BODY}",
        f"{_SQL} -- c\n{_BODY}",
        f"{_SQL} {_BODY} -- c",
        f"SELECT 1; {_SQL} {_BODY} /* c */; SELECT 2",
    ],
)
def test_a_programs_comment_is_written_once(sql: str) -> None:
    converted = _pg(sql).converted_sql
    assert converted.count("/* c */") + converted.count("-- c") == 1
    assert _BODY in converted


def test_the_statements_beside_a_postgresql_program_still_convert() -> None:
    result = _pg(f"CREATE INDEX i ON t (a); {_SQL} SET search_path = public {_BODY}; CREATE INDEX j ON t (b)")
    assert result.converted_sql == (
        f"CREATE INDEX ASYNC i ON t(a); {_SQL} SET search_path = public {_BODY}; "
        "CREATE INDEX ASYNC j ON t(b)"
    )
    assert result.statement_kind is StatementKind.OTHER


@pytest.mark.parametrize(
    ("setting", "name"),
    [
        ("SET work_mem = '64MB'", "work_mem"),
        ("SET statement_timeout TO '5s'", "statement_timeout"),
        ("SET search_path = public SET row_security = off", "row_security"),
    ],
)
def test_a_header_setting_aurora_dsql_refuses_keeps_its_note(setting: str, name: str) -> None:
    for sql in (f"{_SQL} {setting} {_BODY}", f"{_SQL} {_BODY} {setting}", f"{_SQL} {setting} RETURN 1"):
        result = _pg(sql)
        assert result.converted_sql == sql
        assert f"SET {name} is left as written" in _note(result, CODE_SESSION_SETTING)


@pytest.mark.parametrize(
    ("sql", "texts"),
    [
        (
            "CREATE FUNCTION f(language text) RETURNS int LANGUAGE plpython3u AS $$ return 1 $$",
            unsupported_routine_finding_texts("LANGUAGE plpython3u function"),
        ),
        (
            "CREATE PROCEDURE p() AS 'lib', 'sym' LANGUAGE 'C'",
            unsupported_routine_finding_texts("LANGUAGE c procedure"),
        ),
        (
            "CREATE AGGREGATE a (int) (SFUNC = int4pl, STYPE = int)",
            unsupported_routine_finding_texts("aggregate"),
        ),
        (
            "CREATE OR REPLACE AGGREGATE a (int) (SFUNC = int4pl, STYPE = int)",
            unsupported_routine_finding_texts("aggregate"),
        ),
        (
            "CREATE TRIGGER tr AFTER TRUNCATE ON t EXECUTE FUNCTION f()",
            truncate_trigger_finding_texts(),
        ),
        (
            "CREATE TRIGGER tr AFTER INSERT OR TRUNCATE ON t EXECUTE FUNCTION f()",
            truncate_trigger_finding_texts(),
        ),
        (
            "CREATE EVENT TRIGGER e ON ddl_command_start EXECUTE FUNCTION f()",
            ("Aurora DSQL has no event triggers",),
        ),
    ],
)
def test_a_program_aurora_dsql_has_no_kind_of_is_review_needed(sql: str, texts: tuple) -> None:
    result = _pg(sql)
    assert result.converted_sql == sql
    assert result.classification is MANUAL
    assert all(text in _note(result) for text in texts)


@pytest.mark.parametrize(
    "sql",
    [
        "CREATE TRIGGER tr AFTER UPDATE OF truncate ON t FOR EACH ROW EXECUTE FUNCTION f()",
        "CREATE TRIGGER tr AFTER INSERT ON truncate EXECUTE FUNCTION f()",
        "CREATE FUNCTION f(language text) RETURNS int LANGUAGE sql AS $$ SELECT 1 $$",
        "CREATE TABLE t (function INT)",
    ],
)
def test_a_name_truncate_language_or_function_is_no_reason(sql: str) -> None:
    result = _pg(sql)
    assert (result.converted_sql, result.classification) == (sql, AUTO)


def test_an_operator_over_a_function_is_no_program() -> None:
    result = _pg("CREATE OPERATOR === (LEFTARG = int, RIGHTARG = int, FUNCTION = int4eq)")
    assert result.converted_sql is None
    assert CODE_PARSE_ERROR in _codes(result)


def test_a_merge_in_an_atomic_body_kept_as_written_keeps_its_note() -> None:
    result = _pg(
        "CREATE PROCEDURE p() LANGUAGE sql SECURITY DEFINER BEGIN ATOMIC MERGE INTO t USING s "
        "ON t.a = s.a WHEN MATCHED THEN DELETE; MERGE INTO t USING s ON t.a = s.a WHEN MATCHED THEN DELETE; END"
    )
    assert _codes(result) == ["MERGE"]


_FOR_SHARE = "SELECT * FROM t FOR SHARE"
_ROUTINE_HEADS = [
    "CREATE PROCEDURE p() SECURITY DEFINER LANGUAGE sql",
    "CREATE PROCEDURE p() LANGUAGE sql SECURITY INVOKER",
    "CREATE PROCEDURE p() LANGUAGE sql SET search_path = a",
    "CREATE PROCEDURE p() LANGUAGE sql",
    "CREATE FUNCTION f(return int) RETURNS int LANGUAGE sql",
]


@pytest.mark.parametrize("head", _ROUTINE_HEADS)
def test_an_atomic_bodys_first_statement_gets_its_notes(head: str) -> None:
    result = _pg(f"{head} BEGIN ATOMIC {_FOR_SHARE}; END; SELECT 1")
    assert result.converted_sql == f"{head} BEGIN ATOMIC SELECT * FROM t FOR UPDATE; END; SELECT 1"
    assert result.classification is MANUAL and _codes(result) == ["ROW_LOCK_REWRITTEN"]
    # The statement after it converts too.
    twice = _pg(f"{head} BEGIN ATOMIC {_FOR_SHARE}; {_FOR_SHARE}; END")
    assert "FOR SHARE" not in twice.converted_sql and set(_codes(twice)) == {"ROW_LOCK_REWRITTEN"}
    bits = _pg(f"{head} BEGIN ATOMIC SELECT B'101'; END")
    assert bits.classification is MANUAL and _codes(bits) == ["BIT_STRING"]


@pytest.mark.parametrize(
    ("returned", "written", "code"),
    [
        ("B'1'", "b'1'", "BIT_STRING"),
        ("(SELECT id FROM t FOR SHARE)", "(SELECT id FROM t FOR UPDATE)", "ROW_LOCK_REWRITTEN"),
    ],
)
def test_a_returned_expression_gets_its_notes(returned: str, written: str, code: str) -> None:
    head = "CREATE FUNCTION f(x int) RETURNS int LANGUAGE sql RETURN"
    result = _pg(f"{head} {returned}")
    assert result.converted_sql == f"{head} {written}"
    assert result.classification is MANUAL and _codes(result) == [code]


@pytest.mark.parametrize(
    "sql",
    [
        "CREATE FUNCTION f(x int) RETURNS int LANGUAGE sql RETURN x  +  /* c */ 1",
        "CREATE FUNCTION f(x int) RETURNS int LANGUAGE sql BEGIN ATOMIC   SELECT   1; END",
        "CREATE FUNCTION f(x int) RETURNS int LANGUAGE sql BEGIN ATOMIC END",
        # One the converter cannot read.
        "CREATE FUNCTION f(x int) RETURNS int LANGUAGE sql BEGIN ATOMIC SELECT id FROM t ORDER BY id USING <; END",
        # A string body is not read.
        "CREATE FUNCTION f(x int) RETURNS int LANGUAGE sql AS $$ SELECT id FROM t FOR SHARE $$",
    ],
)
def test_a_body_with_nothing_to_note_is_kept_as_written(sql: str) -> None:
    result = _pg(sql)
    assert result.converted_sql == sql and result.classification is AUTO
