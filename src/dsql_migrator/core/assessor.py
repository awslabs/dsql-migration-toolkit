# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Compatibility assessment rule engine for MySQL/PostgreSQL -> Aurora DSQL migration.

The :class:`CompatibilityAssessor` evaluates a source inventory against a
declarative, extensible list of :class:`Rule` objects and produces an
:class:`~dsql_migrator.core.models.AssessmentReport`. Each inventory object
(table, view, trigger, routine) is classified as ``AUTO``, ``MANUAL``, or
``UNSUPPORTED`` together with a risk description and a recommended action, and
the report carries a difficulty summary (object counts per classification).

Design guarantees:

- Assessment completeness (Property 8 / Requirement 2.1): every object in the
  inventory ends up with exactly one classification. The engine emits exactly
  one :class:`AssessmentItem` per object; objects matched by zero rules receive
  a default ``AUTO`` classification, so nothing is left unclassified.
- No silent data loss (Property 6 / Requirement 2.2, 2.3): objects that hit a
  DSQL constraint are surfaced as ``MANUAL`` or ``UNSUPPORTED`` with the reason
  and a recommended alternative; they are never silently treated as compatible.

Aggregation strategy when several rules match the same object: the most severe
classification wins (``UNSUPPORTED`` > ``MANUAL`` > ``AUTO``). The governing
rule determines ``rule_id``/``classification`` while the risks and
recommendations of all matched rules are combined so no finding is lost. Rules
are evaluated in declaration order, which breaks ties deterministically.
"""

from __future__ import annotations

import re
from abc import ABC, abstractmethod
from collections import defaultdict
from dataclasses import dataclass
from typing import TYPE_CHECKING, Callable, ClassVar, Iterable, Optional, Sequence

from dsql_migrator.core.dsql_limits import (
    DSQL_MAX_SCHEMAS_PER_DATABASE,
    DSQL_NUMERIC_MAX_PRECISION,
)
from dsql_migrator.core.models import (
    AssessmentConcern,
    AssessmentItem,
    AssessmentReport,
    Classification,
    ConversionNoteKind,
    EffortLevel,
    ForeignKeyDef,
    ObjectType,
    SourceInventory,
    SourceType,
    TableDef,
    TargetInventory,
)
from dsql_migrator.core.pg_names import pg_fold_unquoted

if TYPE_CHECKING:
    from dsql_migrator.core.source_time_zone import SourceZone

# Ordering used to pick the governing classification when several rules match
# the same object. Higher value means more severe.
_SEVERITY: dict[Classification, int] = {
    Classification.AUTO: 0,
    Classification.MANUAL: 1,
    Classification.UNSUPPORTED: 2,
}

# Ordering used to pick the most demanding effort when several rules match the
# same object. Higher value means more effort.
_EFFORT_ORDER: dict[EffortLevel, int] = {
    EffortLevel.SIMPLE: 0,
    EffortLevel.MEDIUM: 1,
    EffortLevel.SIGNIFICANT: 2,
}

# Object kinds used as the canonical unit of classification (Property 8).
KIND_TABLE = "table"
KIND_VIEW = "view"
KIND_TRIGGER = "trigger"
KIND_ROUTINE = "routine"
KIND_PROCEDURE = "procedure"
KIND_FUNCTION = "function"
KIND_EVENT = "event"
# A PostgreSQL sequence no column owns. Not an inventory object: it is read by the
# Evaluation probe (see core.catalog_postgres) and reported on its own.
KIND_SEQUENCE = "sequence"

# User-facing label per object kind. Lives here, beside the KIND_* constants, because all
# three surfaces need it: the Evaluation list headings, the UI chart axis and the HTML
# export's chart. It was UI-only, so the chart axes showed the raw enum ("PROCEDURE") while
# the list beside them said "Stored procedures" -- the same object named two ways on one
# screen.
KIND_LABELS: dict[str, str] = {
    "TABLE": "Tables",
    "VIEW": "Views",
    "TRIGGER": "Triggers",
    "ROUTINE": "Routines",
    "PROCEDURE": "Stored procedures",
    "FUNCTION": "Functions",
    "EVENT": "Events",
    "SEQUENCE": "Sequences",
    "DATABASE": "Database / cluster-level",
}


def kind_label(kind: str) -> str:
    """Return the friendly label for an object ``kind`` (unknown kinds title-case)."""
    return KIND_LABELS.get(kind, kind.title())


# Map a collected routine's subtype to the assessment kind so stored procedures
# and functions are categorized separately (a generic routine falls back).
_ROUTINE_KIND_BY_TYPE: dict[ObjectType, str] = {
    ObjectType.PROCEDURE: KIND_PROCEDURE,
    ObjectType.FUNCTION: KIND_FUNCTION,
}


def _routine_kind(routine: object) -> str:
    """Return the assessment kind for a collected routine (procedure/function)."""
    return _ROUTINE_KIND_BY_TYPE.get(
        getattr(routine, "object_type", None), KIND_ROUTINE
    )
# Synthetic kind for cluster/inventory-level findings (not a single object).
KIND_DATABASE = "database"

# Aurora DSQL database limits ("Cluster quotas and database limits", CHAP_quotas): none is
# configurable, and each is enforced at CREATE time with SQLSTATE 54000 -- so a migration
# that needs more is a planning-time blocker, not something an apply can work around. The
# schema limit is shared with the apply (core/dsql_limits.py holds it and its source).
_MAX_TABLES_PER_DATABASE = 1000
_MAX_SCHEMAS_PER_DATABASE = DSQL_MAX_SCHEMAS_PER_DATABASE
_MAX_VIEWS_PER_DATABASE = 5000

# Rule id -> (plural noun, limit) of each database-level limit check. The Evaluation score
# names the limit from this when an item blocks the migration, so the wording and the
# number live in one place.
DSQL_DATABASE_LIMITS: dict[str, tuple[str, int]] = {
    "TABLE_COUNT_LIMIT": ("tables", _MAX_TABLES_PER_DATABASE),
    "SCHEMA_COUNT_LIMIT": ("schemas", _MAX_SCHEMAS_PER_DATABASE),
    "VIEW_COUNT_LIMIT": ("views", _MAX_VIEWS_PER_DATABASE),
}

# Aurora DSQL creates ``public`` in every database, so the migration never adds it. The
# quota is on USER-CREATED schemas, which ``public`` is not, so it is left out of the count.
_BUILTIN_TARGET_SCHEMA = "public"

# MySQL spatial base types with no native DSQL (PostgreSQL 16) equivalent. The
# converter does NOT block these: it auto-substitutes each column to ``bytea``
# and preserves the raw WKB bytes end-to-end, so they are flagged MANUAL (review
# whether raw bytea suffices) rather than UNSUPPORTED (redesign required).
_SPATIAL_TYPE_BASES = frozenset(
    {
        "geometry",
        "point",
        "linestring",
        "polygon",
        "multipoint",
        "multilinestring",
        "multipolygon",
        "geometrycollection",
        # MySQL 8.0+ reports GEOMETRYCOLLECTION as "geomcollection" in COLUMN_TYPE.
        "geomcollection",
    }
)

# DSQL hard limit: at most 255 columns per table (cluster quotas/database limits).
_MAX_COLUMNS_PER_TABLE = 255

# DSQL hard limit: at most 24 indexes per table -- error 54000 "more than 24 indexes
# per table are not allowed" (MySQL allows 64). The PRIMARY KEY index COUNTS toward
# this budget: verified against a live cluster, where the 24th CREATE INDEX on a table
# that already had a PK failed and pg_indexes then showed 24 rows including the PK. So
# a migrated table (it has a primary key: the tool requires one, since Full Load pages by
# it and CDC applies by it) can carry at most 23 SECONDARY indexes, which is what the
# source's reflected index list is compared against.
_MAX_INDEXES_PER_TABLE = 24
_MAX_SECONDARY_INDEXES_PER_TABLE = _MAX_INDEXES_PER_TABLE - 1

# DSQL hard limit: a primary key or secondary index may span at most 8 columns --
# error 54011 "more than 8 column keys in an index are not supported" (the quotas page's
# wording, and what a nine-column primary key gets live). MySQL allows up to 16
# columns per index, so a 9..16-column source key is a real schema the assessment
# has to flag: the PK failure lands when the table DDL is applied, and a secondary
# index's failure wherever its CREATE INDEX ASYNC runs (normally Schema Conversion's
# apply, on the empty table) -- which is why the converter leaves such an index out.
_MAX_KEY_COLUMNS = 8

# DSQL's documented maximum numeric precision (core/dsql_limits.py holds the figure and its
# sources). Was 38 -- the limit the service enforced when this rule was written -- and while
# it said 38 this rule graded a perfectly migratable numeric(40,10) UNSUPPORTED ("a
# redesign is required") and the converter narrowed it, losing digits DSQL would have
# stored. MySQL caps DECIMAL at 65, so in practice only a PostgreSQL source can reach this
# at all.
_MAX_NUMERIC_PRECISION = DSQL_NUMERIC_MAX_PRECISION

# The MySQL base types whose values can exceed Aurora DSQL's 1 MiB per-value limit, so a
# large enough value cannot be stored and must be reviewed: the MEDIUM*/LONG* TEXT and BLOB
# families (16 MiB / 4 GiB), and ``json``. A MySQL JSON document is bounded only by
# max_allowed_packet (at most 1 GiB) and converts to DSQL ``json``, whose 1 MiB limit
# applies to the COMPRESSED size -- that moves the cap rather than removing it (see
# ``_PG_OVERSIZED_LOB_BASES`` below: a compression measurement does not overrule a
# documented quota). Leaving ``json`` out kept Evaluation, the Schema Conversion note, the
# exclusion offer and the size check silent, so an oversized document surfaced only as a
# quarantined or dead-lettered row. Plain TEXT/BLOB (64 KiB) stay out. Like the PostgreSQL
# set, this is a ceiling, not a prediction.
_OVERSIZED_LOB_BASES = frozenset(
    {"mediumtext", "longtext", "mediumblob", "longblob", "json"}
)

# The PostgreSQL counterpart. Lives here, beside the MySQL set, because three layers need
# the SAME answer -- Evaluation (PgOversizedLobRule), Schema Conversion
# (_pg_oversized_lob_warning) and the UI's exclusion offer
# (ui/data_migration/_models.lob_exclusion_candidates) -- and it was previously defined in
# the UI layer only, which is why Evaluation and Schema Conversion stayed silent.
#
# ``json``/``jsonb`` ARE included. An earlier comment excluded them as "stored differently
# and not hit by the text 1 MiB cap the same way"; that is wrong, and the mistake it repeats
# is the one v0.1.468 spent a release reverting -- a compression measurement does not
# overrule a documented quota. Per the Aurora DSQL "Supported data types" page: the 1 MiB
# per-value limit applies to bytea, text, json AND jsonb; DSQL auto-compresses
# text/varchar/bpchar AND json/jsonb, so compression cannot discriminate between them (if it
# justified dropping json it would equally justify dropping text, leaving the set empty);
# and for json/jsonb the limit applies to the COMPRESSED size, which relocates the cap
# rather than removing it. This set answers "can a value here exceed 1 MiB", i.e. it is a
# ceiling, not a prediction -- which is all the exclusion offer and the MANUAL flag claim.
# https://docs.aws.amazon.com/aurora-dsql/latest/userguide/working-with-postgresql-compatibility-unsupported-features.html
_PG_OVERSIZED_LOB_BASES = frozenset({"text", "bytea", "json", "jsonb"})


def _is_unbounded_pg_character(mysql_type: str) -> bool:
    """True for a PostgreSQL ``character varying`` / ``character`` with NO length limit.

    An unbounded ``varchar`` is semantically identical to ``text`` and can likewise exceed
    1 MiB, but it cannot be expressed through :func:`_base_type` alone: ``format_type``
    renders it as ``character varying`` and ``_base_type`` collapses BOTH that and
    ``character varying(50)`` to ``character``, so matching on the base type would wrongly
    flag every bounded varchar. The length modifier is therefore read off the FULL type
    string: no ``(`` means no limit.
    """
    normalized = " ".join((mysql_type or "").strip().lower().split())
    if "(" in normalized:
        return False
    # ``character``/``char`` are deliberately absent: PostgreSQL renders a modifier-less
    # char as ``character(1)`` (format_type always emits the length), so a bare spelling
    # cannot arrive from a PG source -- and if it somehow did, treating a 1-character column
    # as unbounded would be a false alarm. ``bpchar`` is the one bare unbounded spelling.
    return normalized in ("character varying", "varchar", "bpchar")


# The PostgreSQL oversized-LOB types split by what the type DECLARES, which is what decides
# how severely to grade the finding:
#
# * ``bytea``/``json``/``jsonb`` exist to hold a document or a blob -- choosing one IS the
#   intent to store something large, so "no length limit" is the risk itself. Graded a LOSS,
#   the same as Evaluation grades MySQL's mediumblob/longblob/mediumtext/longtext/json, every
#   member of which is likewise a deliberately-large type. This keeps the two engines in
#   step: a ``bytea`` column holding 1,114,112 bytes must not read "Ready" on PostgreSQL
#   while the identical ``longblob`` reads "Moderate effort" on MySQL.
# * An unbounded ``text``/``varchar`` is PostgreSQL's IDIOMATIC way to spell an ordinary short
#   string (names, emails, SKUs). Grading those a LOSS put an 18-table schema of perfectly
#   ordinary columns into per-table manual work -- measured -- which is the noise the v0.1.495
#   downgrade was for. Graded a RECOMMENDATION: something to check, not work to budget.
#
# MySQL has no idiomatic-short member in its set (plain ``text`` is excluded as too small to
# exceed 1 MiB, and ``json`` is a document type like PostgreSQL json/jsonb), which is why it
# needs no such split -- in EVALUATION a MySQL ``json`` column grades exactly like a
# PostgreSQL one. Schema Conversion does not: its MySQL note stays a RECOMMENDATION (as it
# always has been for LONGTEXT/LONGBLOB), while the PostgreSQL note for bytea/json/jsonb
# is a LOSS (``converter._oversized_lob_warning`` vs ``_pg_oversized_lob_warning``).
_PG_LOB_DELIBERATELY_LARGE = frozenset({"bytea", "json", "jsonb"})


def pg_lob_is_deliberately_large(mysql_type: str) -> bool:
    """True when the PG type itself declares an intent to store something large."""
    return _base_type(mysql_type) in _PG_LOB_DELIBERATELY_LARGE


def pg_columns_bounded_by_check(table: "TableDef") -> "set[str]":
    """Column names a CHECK constraint restricts to a finite set of LITERALS.

    Such a column cannot hold an oversized value however unbounded its TYPE is: a
    ``status text`` limited to ``('active','inactive','out_of_stock')`` can only ever hold
    one of three short strings. Reporting it as a 1 MiB risk is a false statement, and it
    buries the genuine one -- a workshop Evaluation listed a real 1,114,112-byte ``bytea``
    at the same grade as two CHECK-limited enums.

    The constraint text is ALREADY captured and already displayed in the same report (the
    dropped-CHECK note quotes each name and expression), so this reads data the tool holds
    rather than adding a probe. Parsed with sqlglot, not matched with a regex, because
    PostgreSQL rewrites ``IN (...)`` to ``= ANY (ARRAY[...::text])`` -- the literal form is
    not what the user typed.

    Only the finite-literal-set form is recognised. A ``length(col) <= n`` CHECK also bounds
    a column, but deciding "small enough" needs a byte-vs-character judgement (a 1 MiB cap
    against a character count that can be 4 bytes each), so it is deliberately NOT claimed
    here -- such a column is still reported, which is the safe direction. A CHECK that merely
    mentions the column (``notes <> ''``) bounds nothing and is correctly not matched.
    """
    import sqlglot
    from sqlglot import exp

    bounded: set[str] = set()
    for check in getattr(table, "check_constraints", None) or []:
        expression = (getattr(check, "expression", "") or "").strip()
        if not expression:
            continue
        # A NOT VALID constraint was never checked against the rows ALREADY stored, so it
        # proves nothing about existing data: a multi-megabyte value written before the
        # constraint was added is still there, and Full Load reads exactly those rows.
        # Treating it as a bound hid precisely the value that would fail to load.
        if getattr(check, "not_valid", False):
            continue
        try:
            tree = sqlglot.parse_one(f"SELECT {expression}", read="postgres")
        except Exception:  # noqa: BLE001 - an unparsable CHECK simply bounds nothing
            continue

        def _conjuncts(node):
            """The top-level AND-conjuncts of the expression.

            Only a conjunct BOUNDS the column. Searching the whole tree for an EQ/In node
            instead made two shapes suppress a genuine risk, both verified live:
            ``status = ANY (ARRAY['a','b']) OR body IS NOT NULL`` (the OR means a row can
            satisfy the CHECK via the other branch, so ``status`` may hold anything), and
            ``NOT (other = ANY (ARRAY['x','y']))`` (the negation permits everything EXCEPT
            those two). Both excluded the column and hid the risk.
            """
            if isinstance(node, exp.Paren):
                return _conjuncts(node.this)
            if isinstance(node, exp.And):
                return _conjuncts(node.this) + _conjuncts(node.expression)
            return [node]

        def _all_literals(nodes) -> bool:
            # CAST('a' AS TEXT) is how PostgreSQL stores 'a'::text, so unwrap one level.
            for node in nodes:
                inner = node.this if isinstance(node, exp.Cast) else node
                if not isinstance(inner, exp.Literal):
                    return False
            return bool(nodes)

        root = tree.expressions[0] if isinstance(tree, exp.Select) else tree
        for conjunct in _conjuncts(root):
            if isinstance(conjunct, exp.Paren):
                conjunct = conjunct.this
            # `col = ANY (ARRAY[...])` -- what PostgreSQL stores an IN-list as.
            if isinstance(conjunct, exp.EQ):
                eq = conjunct
                column = eq.this
                right = eq.expression
                if not isinstance(column, exp.Column):
                    continue
                if not isinstance(right, exp.Any):
                    continue
                # ``Any.this`` is a Paren wrapping the Array for the PostgreSQL
                # ``= ANY (ARRAY[...])`` spelling, so unwrap before looking for the Array.
                array = right.this
                while isinstance(array, exp.Paren):
                    array = array.this
                if isinstance(array, exp.Array) and _all_literals(array.expressions):
                    bounded.add(column.name)
            # A literal `col IN (...)`, for a source that stores it that way.
            elif isinstance(conjunct, exp.In):
                column = conjunct.this
                if isinstance(column, exp.Column) and _all_literals(
                    conjunct.args.get("expressions") or []
                ):
                    bounded.add(column.name)
    return bounded


def pg_oversized_lob_column_names(table: "TableDef") -> "list[str]":
    """Columns of ``table`` that can genuinely hold a value over DSQL's 1 MiB limit.

    The TYPE predicate plus the CHECK exclusion above, in one place, so Evaluation, Schema
    Conversion and the UI's exclusion offer cannot disagree about which columns are at risk.
    A domain column is judged by its base type (``pg_storage_type``): a domain over text,
    bytea, json or jsonb holds the same values as its base, under the same limit.
    """
    # Lazy: importing converter_postgres loads this module, so an eager import is a cycle.
    from dsql_migrator.core.converter_postgres import pg_storage_type

    bounded = pg_columns_bounded_by_check(table)
    return [
        column.name
        for column in table.columns
        if is_pg_oversized_lob_type(pg_storage_type(column)) and column.name not in bounded
    ]


def pg_not_null_domain_sentence(names: "Sequence[str]") -> str:
    """The sentence an oversized-LOB note's "or exclude the column" advice needs when some
    of its columns cannot be excluded because their PostgreSQL domain is NOT NULL (the
    ``column_exclusion`` B5 refusal), naming them as given, and the way to make one
    excludable (B5 follows the applied type); ``""`` for none. Pure."""
    if not names:
        return ""
    return (
        f" A column whose domain is NOT NULL cannot be excluded ({', '.join(names)}): the "
        "domain refuses the NULL an excluded column gets. To exclude one, change its type "
        "in Schema Conversion's target DDL to the type its domain is built on."
    )


def is_pg_oversized_lob_type(mysql_type: str) -> bool:
    """True when this PostgreSQL column type can hold a value over DSQL's 1 MiB limit."""
    return (
        _base_type(mysql_type) in _PG_OVERSIZED_LOB_BASES
        or _is_unbounded_pg_character(mysql_type)
    )

# MySQL base types with no native DSQL equivalent that map to text, losing their
# allowed-value/domain semantics (manual review).
_ENUM_SET_BASES = frozenset({"enum", "set"})

# MySQL fixed-point base types whose precision must fit the DSQL numeric maximum.
_DECIMAL_BASES = frozenset({"decimal", "numeric", "dec", "fixed"})

# MySQL index types with no Aurora DSQL equivalent.
_UNSUPPORTED_INDEX_TYPES = frozenset({"fulltext", "spatial"})

# Captures the precision (first parenthesized integer) of a DECIMAL declaration.
_DECIMAL_PRECISION_RE = re.compile(r"\(\s*(\d+)")

# TINYINT(1) is MySQL's boolean convention (also the BOOL/BOOLEAN alias, which
# information_schema reports as ``tinyint(1)``); a wider TINYINT(n) is a normal
# small integer. Matches an explicit ``(1)`` display width only.
_TINYINT_ONE_RE = re.compile(r"^\s*tinyint\s*\(\s*1\s*\)", re.IGNORECASE)

# A trailing UNSIGNED attribute (also implied by ZEROFILL). Used to keep the boolean
# convention for SIGNED tinyint(1) only -- tinyint(1) unsigned maps to smallint.
_UNSIGNED_RE = re.compile(r"\b(unsigned|zerofill)\b", re.IGNORECASE)


@dataclass(frozen=True)
class ObjectKey:
    """Stable identity of an inventory object: its kind plus name."""

    kind: str
    name: str


@dataclass(frozen=True)
class Finding:
    """A single rule match against one inventory object."""

    object: ObjectKey
    rule_id: str
    classification: Classification
    risk: str
    recommendation: str
    effort: Optional[EffortLevel] = None
    # Defaults to LOSS -- a real gap -- which is what every rule historically reported.
    # A rule whose finding is throughput advice on an otherwise-correct conversion opts
    # into RECOMMENDATION; see AutoIncrementRule.
    note_kind: ConversionNoteKind = ConversionNoteKind.LOSS


def _base_type(mysql_type: str) -> str:
    """Return the lower-cased base type token of a MySQL type declaration.

    For example ``"VARCHAR(100)"`` -> ``"varchar"`` and ``"INT UNSIGNED"`` ->
    ``"int"``.
    """
    token = mysql_type.strip().lower()
    for separator in ("(", " "):
        index = token.find(separator)
        if index != -1:
            token = token[:index]
    return token


def _is_case_insensitive_collation(collation: str | None) -> bool:
    """Return ``True`` for a MySQL case-insensitive collation (``*_ci``)."""
    return bool(collation) and collation.strip().lower().endswith("_ci")


def _is_tinyint_one(mysql_type: str) -> bool:
    """Return ``True`` for ``TINYINT(1)`` (MySQL's boolean convention / BOOL).

    ``TINYINT(1) UNSIGNED`` is EXCLUDED to match the converter: an unsigned tinyint(1)
    parses to UTINYINT and is range-widened to smallint (not boolean), so flagging it
    as "mapped to boolean" would warn about a 0/1-load-failure that never happens and
    misdescribe the real smallint mapping. Signed ``tinyint(1)`` is the boolean case.
    """
    text = mysql_type or ""
    if _UNSIGNED_RE.search(text):
        return False
    return bool(_TINYINT_ONE_RE.match(text))


# ---------------------------------------------------------------------------
# Rule abstraction and concrete rules
# ---------------------------------------------------------------------------


class Rule(ABC):
    """A single compatibility rule.

    A rule inspects the inventory and emits a :class:`Finding` for every object
    it flags. Rules are stateless and extensible: new rules can be added to the
    list passed to :class:`CompatibilityAssessor` without changing the engine.
    """

    rule_id: ClassVar[str]

    @abstractmethod
    def evaluate(self, inventory: SourceInventory) -> list[Finding]:
        """Return findings for every object this rule flags in ``inventory``."""
        raise NotImplementedError


def foreign_key_clauses_kept(
    foreign_keys: "Sequence[ForeignKeyDef]", *, is_postgres: bool = False
) -> str:
    """The sentence naming each key's MATCH FULL and DEFERRABLE / INITIALLY clauses, which
    the re-created key keeps (G152), and, for a PostgreSQL source, the one naming each ON
    DELETE SET NULL / SET DEFAULT column list, which it keeps too (G193), as the DDL writes
    them; ``""`` when no key has one (every MySQL key). Shared by FK_PRESERVED and the
    Schema Conversion note, so both steps say the same."""
    from dsql_migrator.core.converter import _foreign_key_on_delete

    entries = []
    for fk in foreign_keys:
        clauses = ["MATCH FULL"] if fk.match_full else []
        if fk.is_deferrable:
            clauses.append(
                "DEFERRABLE INITIALLY " + ("DEFERRED" if fk.initially_deferred else "IMMEDIATE")
            )
        if clauses:
            entries.append(f"{fk.name} ({', '.join(clauses)})")
    listed = [
        f"{fk.name} (ON DELETE {_foreign_key_on_delete(fk, is_postgres=True)})"
        for fk in foreign_keys
        if is_postgres and fk.on_delete_set_columns
    ]
    kept = ""
    if entries:
        kept += (
            " Their deferral and matching are kept as the source declares them: "
            + ", ".join(entries)
            + "."
        )
    if listed:
        kept += (
            " Their ON DELETE column lists are kept, so a deleted parent row sets only the "
            "listed key columns, as on the source: " + ", ".join(listed) + "."
        )
    return kept


class ForeignKeyRule(Rule):
    """Note tables that declare foreign keys (Aurora DSQL enforces them, as of 2026-08).

    Foreign keys convert cleanly: the converter preserves them and re-creates them on
    DSQL as a post-load ``ADD CONSTRAINT`` pass (at cut over for a CDC migration), so
    this is ADVICE, not a compatibility gap -- filed as a ``RECOMMENDATION`` (like
    ``AutoIncrementRule``) so it reads "RECOMMENDED", never inflates the effort
    estimate, and stays consistent with the Schema Conversion note for the same key.
    The wording leads with what is true ("converts cleanly") and carries the runtime
    caveats DSQL documents so the operator sees them at planning time. A PostgreSQL key's
    DEFERRABLE / INITIALLY DEFERRED and MATCH FULL are kept, and named (G152), as is its ON
    DELETE column list (G193); a PostgreSQL 18 NOT ENFORCED key is not created, and has its
    own finding (PG_FK_NOT_ENFORCED).
    """

    rule_id = "FK_PRESERVED"

    def __init__(self, *, is_postgres: bool = False) -> None:
        """``is_postgres``: a PostgreSQL source, whose ON DELETE column lists the keys keep
        (G193)."""
        self._is_postgres = is_postgres

    def evaluate(self, inventory: SourceInventory) -> list[Finding]:
        findings: list[Finding] = []
        for table in inventory.tables:
            enforced = [fk for fk in table.foreign_keys if fk.created_on_target]
            if enforced:
                names = ", ".join(fk.name for fk in enforced)
                findings.append(
                    Finding(
                        object=ObjectKey(KIND_TABLE, table.name),
                        rule_id=self.rule_id,
                        classification=Classification.MANUAL,
                        risk=(
                            f"Foreign key constraints ({names}) convert cleanly and "
                            "are re-created on Aurora DSQL after the data load."
                            + foreign_key_clauses_kept(enforced, is_postgres=self._is_postgres)
                            + " DSQL enforces them with commit-time optimistic "
                            "concurrency, so DML on referenced/referencing tables incurs "
                            "extra reads."
                        ),
                        recommendation=(
                            "No action needed -- foreign keys are preserved "
                            "automatically. Benchmark write-heavy child/parent tables "
                            "(the extra reads add cost), and note that CASCADE / SET "
                            "NULL / SET DEFAULT actions count toward DSQL's 3000-row "
                            "transaction limit. To skip re-creating them, disable "
                            "foreign-key preservation in Schema Conversion."
                        ),
                        note_kind=ConversionNoteKind.RECOMMENDATION,
                    )
                )
        return findings


# How many CHECK expressions / view matches one finding spells out before it summarises
# the rest. A finding is rendered into a UI card, a text report and an HTML report, so an
# unbounded string is unusable in all three -- but the remainder is always COUNTED, never
# silently dropped (an invisible truncation would be its own false reassurance).
_MAX_CHECKS_SHOWN = 6
_MAX_VIEW_MATCHES_SHOWN = 6


class CheckConstraintRule(Rule):
    """Flag tables with a CHECK constraint (not re-emitted by the converter).

    Aurora DSQL supports CHECK, but the converter does not translate an arbitrary
    source expression (it may use MySQL-only functions/operators), so a source-enforced
    CHECK would otherwise be silently dropped -- the table would read AUTO/"no issues"
    while losing a constraint. Flagging it MANUAL surfaces the loss (Property 8) so the
    operator can re-create the check on the target by hand where the expression is
    DSQL-compatible.
    """

    rule_id = "CHECK_CONSTRAINT_DROPPED"

    def evaluate(self, inventory: SourceInventory) -> list[Finding]:
        findings: list[Finding] = []
        for table in inventory.tables:
            if table.check_constraints:
                # Show the EXPRESSION, because that is the only thing that answers the
                # question this finding asks. MySQL auto-names an unnamed CHECK
                # ``<table>_chk_N``, so from names alone a trivially portable
                # ``amount > 0`` and an unportable ``json_valid(payload)`` were
                # indistinguishable -- yet the recommendation asked the operator to judge
                # "if its expression is Aurora DSQL-compatible" and to size the work.
                # ``CheckConstraintDef.expression`` is populated by both introspectors and
                # its own docstring says it is "kept for display so the operator can
                # re-create the check on the target by hand"; Schema Conversion already
                # prints it. Bounded like the v0.1.525 fix: the first few in full, the rest
                # named with a count, since one finding renders into a UI card and two
                # report formats. Value-free by nature -- a CHECK expression is schema
                # DDL, not row data.
                shown = table.check_constraints[:_MAX_CHECKS_SHOWN]
                rest = table.check_constraints[_MAX_CHECKS_SHOWN:]
                names = ", ".join(
                    f"{c.name}: CHECK ({c.expression})" if c.expression else c.name
                    for c in shown
                )
                if rest:
                    names += (
                        f", and {len(rest)} more ("
                        + ", ".join(c.name for c in rest)
                        + ")"
                    )
                findings.append(
                    Finding(
                        object=ObjectKey(KIND_TABLE, table.name),
                        rule_id=self.rule_id,
                        classification=Classification.MANUAL,
                        risk=(
                            f"CHECK constraint(s) are not carried over by the converter, "
                            f"so the source's value rules would be lost on the target -- "
                            f"{names}."
                        ),
                        recommendation=(
                            "Re-create each CHECK on the target by hand when its "
                            "expression above uses only functions and operators Aurora "
                            "DSQL accepts (a plain comparison usually ports as-is; a "
                            "MySQL-specific function such as json_valid() does not), or "
                            "enforce the rule in the application layer."
                        ),
                        effort=EffortLevel.SIMPLE,
                    )
                )
        return findings


class CascadeForeignKeyRule(Rule):
    """Flag foreign keys whose referential ACTION cannot survive CDC.

    Distinct from :class:`ForeignKeyRule` (which flags the constraint itself). A
    ``ON DELETE/UPDATE CASCADE``, ``SET NULL`` or ``SET DEFAULT`` makes MySQL change
    CHILD rows on its own, and InnoDB performs that change INSIDE the storage engine
    -- so the resulting child-row writes never reach the binary log (MySQL bug
    #32506, closed as documented behavior; the same reason cascaded actions do not
    fire triggers). Debezium reads the binary log, so a CDC stream simply never sees
    them; and the tool applies foreign keys only at cut over (never while the sink
    streams), so no target-side FK re-performs the cascade in flight. The child rows
    the source cascade removed/nulled are therefore left as ORPHANS on the target: the
    key is still added at cut over (``NOT VALID``, it refuses every new orphan), but
    **Aurora DSQL's validation of the loaded rows fails on them**, and Cut over holds
    Finish on such a key until it validates (G142) -- an actionable per-FK report (the
    orphan count and a query that lists the rows), not silent divergence.

    This is a limitation of every binlog-based CDC tool (Debezium, DMS, Maxwell),
    not of this migrator, but it is invisible unless it is called out BEFORE the
    stream starts -- hence flagging it here, at planning time, rather than leaving
    the operator to discover the blocked constraint at cut-over.
    """

    rule_id = "FK_CASCADE_CDC_GAP"

    def evaluate(self, inventory: SourceInventory) -> list[Finding]:
        findings: list[Finding] = []
        for table in inventory.tables:
            affected = [fk for fk in table.foreign_keys if fk.has_cascade_action]
            if not affected:
                continue
            detail = ", ".join(
                f"{fk.name} ("
                + ", ".join(
                    part
                    for part in (
                        f"ON DELETE {fk.on_delete.upper()}" if fk.on_delete else None,
                        f"ON UPDATE {fk.on_update.upper()}" if fk.on_update else None,
                    )
                    if part
                )
                + ")"
                for fk in affected
            )
            findings.append(
                Finding(
                    object=ObjectKey(KIND_TABLE, table.name),
                    rule_id=self.rule_id,
                    classification=Classification.MANUAL,
                    risk=(
                        f"Foreign keys with automatic referential actions "
                        f"({detail}) change CHILD rows inside the InnoDB engine, so "
                        "those changes are NOT written to the binary log. CDC reads "
                        "the binary log, so it cannot replicate them: the parent "
                        "change arrives on the target but the cascaded child change "
                        "does not, leaving orphaned rows during replication. This "
                        "affects every binlog-based CDC tool (MySQL bug #32506)."
                    ),
                    recommendation=(
                        "Before starting CDC, replace the automatic action with "
                        "EXPLICIT child-row statements in the application (e.g. "
                        "delete the children, then the parent) so the changes are "
                        "logged and replicated. The tool re-creates the foreign key "
                        "on Aurora DSQL only at cut over -- never during replication, "
                        "so the sink is not tripped by out-of-order rows -- and any "
                        "orphaned child rows left by an un-replicated cascade then "
                        "fail Aurora DSQL's validation of that key, which holds the "
                        "cut over until they are fixed, and are reported by the "
                        "Validation orphan check. Quiesce source writes before the "
                        "final cut-over comparison so the divergence is caught."
                    ),
                    effort=EffortLevel.MEDIUM,
                )
            )
        return findings


CDC_TOPIC_NAME_RULE_ID = "CDC_TOPIC_NAME"


def cdc_topic_name_findings(names: "Iterable[str]") -> list[Finding]:
    """The ``CDC_TOPIC_NAME`` advice for the tables ``names`` (qualified, in report order):
    one finding on each table whose Kafka topic holds a character Kafka refuses, and on
    each member of a group whose topics differ only in a '.' against a '_' (judged by
    :func:`~dsql_migrator.core.cdc.topic_name_problems`). :class:`CdcTopicNameRule` reads
    them over the inventory's tables; :func:`with_object_findings` reads them again
    without the tables DOTTED_SCHEMA_NAME marks. Pure."""
    from dsql_migrator.core.cdc import (
        CDC_DEFAULT_TOPIC_PREFIX,
        _shown_name,
        topic_name_problems,
    )

    names = list(dict.fromkeys(names))
    illegal, groups = topic_name_problems(names)
    group_of = {name: group for group in groups for name in group}
    refused = set(illegal)
    findings: list[Finding] = []
    for name in names:
        if name in refused:
            risk = (
                f"CDC cannot stream {_shown_name(name)}: its Kafka topic is named after "
                "its database or schema and its table, and Kafka allows only ASCII "
                "letters, digits, '.', '_' and '-'. A Full load only migration is not "
                "affected."
            )
            recommendation = (
                "With Full load + CDC or CDC only, leave it out of the CDC pipeline: "
                "copy it in a Full load only migration once its writes stop, or rename "
                "it at the source."
            )
        elif name in group_of:
            *first, last = sorted(group_of[name])
            pair = len(first) == 1
            risk = (
                f"CDC can stream only one of {', '.join(first)} and {last}: each "
                f"table's Kafka topic is named {CDC_DEFAULT_TOPIC_PREFIX}.<database or "
                "schema>.<table>, and Kafka does not allow two topics whose names differ "
                "only in a '.' against a '_'. A Full load only migration is not affected."
            )
            recommendation = (
                "With Full load + CDC or CDC only, capture only one of them: copy "
                + (
                    "the other in a Full load only migration once its writes stop, or "
                    "rename one at the source."
                    if pair
                    else "the others in a Full load only migration once their writes "
                    "stop, or rename all but one at the source."
                )
            )
        else:
            continue
        findings.append(
            Finding(
                object=ObjectKey(KIND_TABLE, name),
                rule_id=CDC_TOPIC_NAME_RULE_ID,
                classification=Classification.MANUAL,
                risk=risk,
                recommendation=recommendation,
                note_kind=ConversionNoteKind.RECOMMENDATION,
            )
        )
    return findings


class CdcTopicNameRule(Rule):
    """Advise on tables CDC cannot stream because of their Kafka topic's name.

    CDC names each table's Kafka topic ``dsqlcdc.<database or schema>.<table>``, and Kafka
    refuses two kinds of topic name: one holding a character other than ASCII letters,
    digits, '.', '_' and '-', and the second of two names that differ only in a '.'
    against a '_' (``shop.orders.v2`` with ``shop.orders_v2``). Data Migration refuses such
    a capture before Start CDC (:func:`~dsql_migrator.core.cdc.topic_name_refusal`); this
    says it at planning time, judged as that check judges CDC infrastructure whose sink
    plugin streams a table whose name holds a '.'
    (:func:`~dsql_migrator.core.cdc.topic_name_problems`), so such a name gets nothing on
    its own. A Full load only migration is not affected, so this is ADVICE, filed as a
    ``RECOMMENDATION`` like FK_PRESERVED: the table stays AUTO, is not an AI candidate, and
    adds no effort (:func:`cdc_topic_name_findings`).

    A '.' inside a database or schema name is DOTTED_SCHEMA_NAME, which the catalog read
    decides (:func:`dotted_schema_findings`), so this rule, reading the inventory alone,
    still counts such a table. :func:`with_object_findings` sets that right when it adds
    the DOTTED_SCHEMA_NAME findings, as Data Migration judges them: such a table cannot be
    migrated at all, so it gets no CDC advice and is no other table's twin.
    """

    rule_id = CDC_TOPIC_NAME_RULE_ID

    def evaluate(self, inventory: SourceInventory) -> list[Finding]:
        return cdc_topic_name_findings(table.name for table in inventory.tables)


# What Aurora DSQL's PL/pgSQL cannot run, in the words the trigger and routine findings
# (and Schema Conversion's notes on the same objects) share. A ``FOR ... IN query`` loop
# IS supported -- only explicit cursors and cursor FOR loops are not -- so the advice
# never sends a query loop to the application.
_PLPGSQL_GAPS = (
    "Aurora DSQL's PL/pgSQL has no EXCEPTION blocks, no explicit cursors (CURSOR, "
    "REFCURSOR, OPEN/FETCH) or cursor FOR loops, no RAISE LOG/DEBUG, and no "
    "system-reserved error codes in RAISE (a FOR ... IN query loop works)."
)

# When a re-created trigger may exist on the target. The rows Full Load and CDC copy
# already hold what the source trigger did -- MySQL's row-based binlog and PostgreSQL's
# logical decoding both carry the trigger's own row changes -- so a target trigger that
# fires while they write does it a second time. (The one source effect missing from the
# stream is a MySQL InnoDB cascade, which FK_CASCADE_CDC_GAP reports.) Engine-neutral, so
# a PostgreSQL finding never names MySQL.
TRIGGER_TIMING = (
    "Create it on the target only after the data load. For a CDC migration, that means "
    "at cut over, after the final drain. The rows Full Load and CDC copy already hold "
    "what the source trigger did, so a target trigger that exists while they write "
    "applies it again, and its own writes count toward each batch's 3,000-row "
    "transaction. A Drop & reload or Replace drops the table's triggers; re-create them "
    "afterwards."
)


def trigger_finding_texts(*, is_postgres: bool) -> tuple[str, str]:
    """``(risk, recommendation)`` for a source trigger, which this tool does not migrate.

    Aurora DSQL supports triggers with a PL/pgSQL trigger function, so the trigger is
    re-created by hand: a MySQL one is rewritten, a PostgreSQL one can usually be re-created
    from its definition. The trigger's function is graded on its own only when the routine
    collector lists it; one it does not is covered by a sentence of the PostgreSQL advice:
    a built-in one (in pg_catalog, such as suppress_redundant_updates_trigger(); live,
    Aurora DSQL, 2026-12-19) exists on Aurora DSQL, and any other (extension-owned, or in a
    schema outside the sweep) does not. A PostgreSQL trigger that fires on TRUNCATE has
    texts of its own (:func:`truncate_trigger_finding_texts`; :func:`trigger_finding_parts`
    picks). Shared by Evaluation's ``TRIGGER_UNSUPPORTED`` and Schema Conversion's note on
    the trigger, so the two steps say the same thing."""
    if is_postgres:
        return (
            "This tool does not migrate triggers. Aurora DSQL supports them (BEFORE, "
            "AFTER and INSTEAD OF; row or statement level; WHEN, UPDATE OF, transition "
            "tables, constraint triggers) with a PL/pgSQL trigger function, so this one "
            "can usually be re-created as it is. Until it is, nothing on the target does "
            "what it did.",
            "Re-create it from its definition (pg_get_triggerdef()) after its trigger "
            "function, which is listed with the functions. If its trigger function is "
            "graded Unsupported for its language, rewrite that function in PL/pgSQL "
            "first. PostgreSQL's built-in trigger functions, such as "
            "suppress_redundant_updates_trigger(), exist on Aurora DSQL. Any other that "
            "is not listed (an extension's function, or one in a schema outside this "
            "migration) does not exist there: write it in PL/pgSQL and create it first, "
            "or move that logic to the application. "
            + TRIGGER_TIMING,
        )
    return (
        "This tool does not migrate triggers. Aurora DSQL supports them with a PL/pgSQL "
        "trigger function, so this MySQL trigger has to be rewritten. Until it is "
        "re-created on the target, nothing there does what it did.",
        "Rewrite its body as a PL/pgSQL function that RETURNS trigger. SET NEW.col = ... "
        "becomes NEW.col := ... followed by RETURN NEW, and SIGNAL becomes RAISE "
        "EXCEPTION. "
        + _PLPGSQL_GAPS
        + " Then run its CREATE FUNCTION and CREATE TRIGGER. "
        + TRIGGER_TIMING,
    )


def truncate_trigger_finding_texts() -> tuple[str, str]:
    """``(risk, recommendation)`` for a PostgreSQL trigger that fires on TRUNCATE (alone or
    with other events; the collector marks it ``unsupported_kind="TRUNCATE trigger"``).

    Aurora DSQL has no TRUNCATE and refuses a TRUNCATE trigger (0A000), so the trigger
    cannot be re-created as it is; its logic moves to a statement-level DELETE trigger,
    which fires once per DELETE -- and the application deletes in batches of at most 3,000
    rows -- and a DELETE also fires the table's row-level DELETE triggers. It also fires on
    the application's ordinary deletes, which TRUNCATE never covered, so its logic must act
    only on the deletes that empty the table (or run from the application), and a trigger
    that only refuses TRUNCATE needs no replacement at all. Still Review needed
    (MANUAL), effort MEDIUM: the logic has an Aurora DSQL form, only the event changes.
    Shared by Evaluation's ``TRIGGER_UNSUPPORTED`` and Schema Conversion's note on the
    trigger."""
    return (
        "This tool does not migrate triggers, and this one fires on TRUNCATE, which has no "
        "Aurora DSQL form: Aurora DSQL has no TRUNCATE and refuses a TRUNCATE trigger.",
        "A trigger that only refuses TRUNCATE needs no replacement: Aurora DSQL has no "
        "TRUNCATE to refuse. Otherwise, on Aurora DSQL the application removes rows with "
        "DELETE, in transactions of at most 3,000 rows, so put this trigger's logic in a "
        "statement-level DELETE trigger with the same timing, created after its trigger "
        "function (a trigger that also fires on other events is re-created without OR "
        "TRUNCATE). A statement-level trigger then fires once per DELETE, so once per "
        "batch, and a DELETE also fires the table's row-level DELETE triggers, which "
        "TRUNCATE did not. The trigger also fires on every other DELETE, not only on the "
        "deletes that empty the table in place of TRUNCATE: make its logic act only on "
        "those (an AFTER trigger can check that the table is now empty), or run that logic "
        "from the application where it empties the table. "
        + TRIGGER_TIMING,
    )


# How the advice on a trigger that does not fire for the application on the source starts:
# Cut over recognises such a trigger by it (ui/cutover_objects.py), so both states share it.
SOURCE_OFF_TRIGGER_ADVICE = (
    "Leave it out: it does not fire for the application on the source, so nothing is lost "
    "without it."
)


def source_off_trigger_finding_texts(state: str, *, on_truncate: bool) -> tuple[str, str]:
    """``(risk, recommendation)`` for a PostgreSQL trigger the application's writes do not
    fire on the source (``state``: the collector's ``source_state``, "disabled" or "replica
    only"). ``on_truncate``: it fires on TRUNCATE too, which Aurora DSQL refuses, so it
    cannot be kept there disabled either."""
    if state == "disabled":
        risk = (
            "This tool does not migrate triggers. This one is disabled on the source, so it "
            "does nothing there and Aurora DSQL needs nothing for it."
        )
    else:
        risk = (
            "This tool does not migrate triggers. This one is replica-only on the source "
            "(ENABLE REPLICA TRIGGER): it fires only in a session that sets "
            "session_replication_role to replica. Aurora DSQL cannot set that, so it would "
            "never fire there."
        )
    if state != "disabled" or on_truncate:
        return risk, SOURCE_OFF_TRIGGER_ADVICE
    return risk, SOURCE_OFF_TRIGGER_ADVICE + (
        " To keep it for later, create it after the data load (at cut over for a CDC "
        "migration) and run ALTER TABLE ... DISABLE TRIGGER on it right after, because a "
        "trigger is created enabled."
    )


def trigger_finding_parts(
    trigger: object, *, is_postgres: bool
) -> tuple[Classification, str, str]:
    """``(classification, risk, recommendation)`` for one collected trigger, shared by
    Evaluation's ``TRIGGER_UNSUPPORTED`` and Schema Conversion's note on it: MANUAL, to
    re-create by hand (:func:`trigger_finding_texts`), worded for a trigger that fires on
    TRUNCATE when the collector marked it so (:func:`truncate_trigger_finding_texts`; only a
    PostgreSQL trigger is ever marked), and before that for one that is disabled or
    replica-only on the source (:func:`source_off_trigger_finding_texts`). Every trigger is
    MANUAL: even a TRUNCATE trigger's logic has an Aurora DSQL form, in a DELETE trigger."""
    state = getattr(trigger, "source_state", None)
    if state:
        on_truncate = bool(getattr(trigger, "unsupported_kind", None))
        return (
            Classification.MANUAL,
            *source_off_trigger_finding_texts(state, on_truncate=on_truncate),
        )
    if getattr(trigger, "unsupported_kind", None):
        return (Classification.MANUAL, *truncate_trigger_finding_texts())
    return (Classification.MANUAL, *trigger_finding_texts(is_postgres=is_postgres))


def routine_finding_texts(noun: str, *, is_postgres: bool) -> tuple[str, str]:
    """``(risk, recommendation)`` for a source function or procedure (``noun``: "function",
    "stored procedure" or "routine"), which this tool does not migrate.

    Aurora DSQL runs SQL and PL/pgSQL functions and procedures, so the routine is
    re-created by hand: a MySQL one is rewritten in PL/pgSQL, a PostgreSQL one can usually
    be re-created from its definition. A PostgreSQL routine in a language other than SQL or
    PL/pgSQL is graded by :func:`unsupported_routine_finding_texts` instead. Shared by
    Evaluation's ``PROC_PLPGSQL`` and Schema Conversion's note on the routine."""
    if is_postgres:
        return (
            f"This tool does not migrate {noun}s. Aurora DSQL runs SQL and PL/pgSQL "
            f"functions and procedures (with CALL and DO), so a {noun} written in either "
            "can usually be re-created as it is.",
            "Check it first, then re-create it from its definition (pg_get_functiondef()) "
            "before anything calls it. "
            + _PLPGSQL_GAPS
            + " A procedure that writes more than 3,000 rows must COMMIT in batches, which "
            "it can do only when it is CALLed at the top level, not inside an explicit "
            "transaction block.",
        )
    return (
        f"This tool does not migrate {noun}s. Aurora DSQL runs SQL and PL/pgSQL functions "
        f"and procedures (with CALL and DO), but this {noun} is written in MySQL's "
        "procedural SQL, so it has to be rewritten.",
        "Rewrite it in PL/pgSQL (LANGUAGE sql for a single query). A cursor loop and its "
        "NOT FOUND handler become a FOR ... IN query loop, and an EXIT handler that only "
        "rolls back and re-signals can go, because the error aborts the transaction "
        "anyway. A handler that catches an error and carries on has no Aurora DSQL form "
        "(there are no EXCEPTION blocks), so that logic moves to the application. Create "
        "it before anything calls it. A procedure that writes more than 3,000 rows must "
        "COMMIT in batches, which it can do only when it is CALLed at the top level, not "
        "inside an explicit transaction block.",
    )


def unsupported_routine_finding_texts(kind: str) -> tuple[str, str]:
    """``(risk, recommendation)`` for a PostgreSQL routine Aurora DSQL cannot host at all
    (``kind``: the collector's ``unsupported_kind``, "aggregate", "window function", or
    "LANGUAGE <lanname> function" / "LANGUAGE <lanname> procedure").

    Aurora DSQL has no CREATE AGGREGATE, a window function can only be written in C, and
    pg_get_functiondef() refuses an aggregate -- so neither is re-created by hand, unlike a
    function or procedure (:func:`routine_finding_texts`). A function or procedure in a
    language other than SQL or PL/pgSQL is refused by CREATE FUNCTION, so it is rewritten in
    PL/pgSQL, or its logic moves to the application."""
    if kind.startswith("LANGUAGE "):
        return (
            f"This {kind} has no Aurora DSQL form: Aurora DSQL creates functions and "
            "procedures only in LANGUAGE sql and LANGUAGE plpgsql, and refuses any other "
            "language.",
            "Rewrite it in PL/pgSQL (LANGUAGE sql for a single query) and create it before "
            "anything calls it. "
            + _PLPGSQL_GAPS
            + " Logic that needs the language itself (a C library, a Python or Perl "
            "module) moves to the application.",
        )
    return (
        f"This {kind} has no Aurora DSQL form: Aurora DSQL has no user-defined aggregates "
        "or window functions.",
        "Compute it in a query (with the built-in aggregate and window functions) or in "
        "the application.",
    )


def routine_noun(routine: object) -> str:
    """The word a finding uses for a collected routine: "stored procedure", "function",
    or "routine" when the collector could not tell."""
    kind = _routine_kind(routine)
    if kind == KIND_PROCEDURE:
        return "stored procedure"
    if kind == KIND_FUNCTION:
        return "function"
    return "routine"


def routine_finding_parts(
    routine: object, *, is_postgres: bool
) -> tuple[Classification, str, str]:
    """``(classification, risk, recommendation)`` for one collected routine, shared by
    Evaluation's ``PROC_PLPGSQL`` and Schema Conversion's note on it: MANUAL, to re-create
    by hand (:func:`routine_finding_texts`), unless the collector marked it a kind Aurora
    DSQL cannot host (a PostgreSQL aggregate, window function, or function or procedure in
    a language other than SQL or PL/pgSQL), which is UNSUPPORTED
    (:func:`unsupported_routine_finding_texts`)."""
    unsupported_kind = getattr(routine, "unsupported_kind", None)
    if unsupported_kind:
        return (Classification.UNSUPPORTED, *unsupported_routine_finding_texts(unsupported_kind))
    return (
        Classification.MANUAL,
        *routine_finding_texts(routine_noun(routine), is_postgres=is_postgres),
    )


class TriggerRule(Rule):
    """Flag triggers: Aurora DSQL supports them, but this tool does not migrate them.

    MANUAL (a LOSS: until it is re-created nothing on the target does what it did), graded
    MEDIUM for a MySQL trigger, whose body is rewritten in PL/pgSQL, and SIMPLE for a
    PostgreSQL one, which can usually be re-created from its definition (its trigger
    function is graded on its own, by :class:`ProcedureRule`). A PostgreSQL trigger that
    fires on TRUNCATE, which Aurora DSQL refuses, is MEDIUM too: its logic moves to a
    statement-level DELETE trigger (:func:`trigger_finding_parts`). One that is disabled or
    replica-only on the source is SIMPLE whatever it fires on: it is left out. The rule id
    predates Aurora DSQL's trigger support and is kept: the docs and saved sessions name it."""

    rule_id = "TRIGGER_UNSUPPORTED"

    def __init__(self, *, is_postgres: bool = False) -> None:
        """``is_postgres`` selects the PostgreSQL wording and grade (see the class)."""
        self._is_postgres = is_postgres

    def evaluate(self, inventory: SourceInventory) -> list[Finding]:
        plain_effort = EffortLevel.SIMPLE if self._is_postgres else EffortLevel.MEDIUM
        findings: list[Finding] = []
        for trigger in inventory.triggers:
            classification, risk, recommendation = trigger_finding_parts(
                trigger, is_postgres=self._is_postgres
            )
            findings.append(
                Finding(
                    object=ObjectKey(KIND_TRIGGER, trigger.name),
                    rule_id=self.rule_id,
                    classification=classification,
                    risk=risk,
                    recommendation=recommendation,
                    effort=(
                        EffortLevel.SIMPLE
                        if getattr(trigger, "source_state", None)
                        else EffortLevel.MEDIUM
                        if getattr(trigger, "unsupported_kind", None)
                        else plain_effort
                    ),
                )
            )
        return findings


class ProcedureRule(Rule):
    """Flag stored procedures and functions: Aurora DSQL runs SQL and PL/pgSQL ones, but
    this tool does not migrate them.

    MANUAL (a LOSS), graded SIGNIFICANT for a MySQL routine, which is rewritten in
    PL/pgSQL, and MEDIUM for a PostgreSQL one, which can usually be re-created from its
    definition once checked against what Aurora DSQL's PL/pgSQL lacks. A PostgreSQL
    aggregate or window function, and a function or procedure in a language other than SQL
    or PL/pgSQL, has no Aurora DSQL form, so it is UNSUPPORTED, SIGNIFICANT
    (:func:`routine_finding_parts`)."""

    rule_id = "PROC_PLPGSQL"

    def __init__(self, *, is_postgres: bool = False) -> None:
        """``is_postgres`` selects the PostgreSQL wording and grade (see the class)."""
        self._is_postgres = is_postgres

    def evaluate(self, inventory: SourceInventory) -> list[Finding]:
        manual_effort = EffortLevel.MEDIUM if self._is_postgres else EffortLevel.SIGNIFICANT
        findings: list[Finding] = []
        for routine in inventory.routines:
            classification, risk, recommendation = routine_finding_parts(
                routine, is_postgres=self._is_postgres
            )
            findings.append(
                Finding(
                    object=ObjectKey(_routine_kind(routine), routine.name),
                    rule_id=self.rule_id,
                    classification=classification,
                    risk=risk,
                    recommendation=recommendation,
                    effort=(
                        EffortLevel.SIGNIFICANT
                        if classification is Classification.UNSUPPORTED
                        else manual_effort
                    ),
                )
            )
        return findings


def event_finding_texts() -> tuple[str, str]:
    """``(risk, recommendation)`` for a MySQL scheduled event, shared by Evaluation's
    ``EVENT_UNSUPPORTED`` and Schema Conversion's note on the event (and so the conversion
    report's "What to do"), so the two steps say the same thing."""
    return (
        "Aurora DSQL has no event scheduler; there is no target to migrate the scheduled "
        "event into.",
        "Reimplement the schedule outside the database, e.g. with Amazon EventBridge "
        "Scheduler invoking a Lambda function that runs its SQL, or that CALLs a PL/pgSQL "
        "procedure re-created from its body.",
    )


class EventRule(Rule):
    """Flag scheduled events (Aurora DSQL has no event scheduler)."""

    rule_id = "EVENT_UNSUPPORTED"

    def evaluate(self, inventory: SourceInventory) -> list[Finding]:
        risk, recommendation = event_finding_texts()
        return [
            Finding(
                object=ObjectKey(KIND_EVENT, event.name),
                rule_id=self.rule_id,
                classification=Classification.UNSUPPORTED,
                risk=risk,
                recommendation=recommendation,
                effort=EffortLevel.SIGNIFICANT,
            )
            for event in inventory.events
        ]


# Why a different key buys throughput (the optional half of every AUTO_INCREMENT finding).
_MONOTONIC_KEY_NOTE = (
    " Separately, for higher insert throughput: DSQL stores rows in primary-key order, so "
    "a monotonically increasing key concentrates writes on one partition."
)


class AutoIncrementRule(Rule):
    """What becomes of a MySQL AUTO_INCREMENT key's value generation, per table.

    Schema Conversion defaults a single-column integer AUTO_INCREMENT key that bigint holds
    to a cached identity (``default_primary_key_strategy``), so the key keeps generating --
    worded like the PostgreSQL rule, whose serial / identity key has the same default. It
    used to keep a plain integer, which reached cut over with no generator: the
    application's INSERTs that leave the key out failed. A ``bigint unsigned`` key (wider
    than an identity's bigint) and a key column inside a composite primary key still lose
    the generation, and say so.
    """

    rule_id = "AUTO_INCREMENT"

    def evaluate(self, inventory: SourceInventory) -> list[Finding]:
        # Lazy: converter imports this module at load time.
        from dsql_migrator.core.converter import (
            IDENTITY_FALLBACK_CAVEAT,
            MYSQL_IDENTITY_DIFFERENCES,
            generated_key_is_integer,
            identity_strategy_applies,
            mysql_identity_is_lossless,
        )

        findings: list[Finding] = []
        for table in inventory.tables:
            column = table.auto_increment_column
            if not column:
                continue
            single = table.primary_key == [column]
            declared = next((c.mysql_type for c in table.columns if c.name == column), "")
            keeps = single and mysql_identity_is_lossless(table)
            if keeps:
                risk = (
                    f"The key from AUTO_INCREMENT column '{column}' converts cleanly AND "
                    "keeps generating values: the default conversion makes it a cached "
                    "identity, so the application still does not supply the key. Two "
                    "things change. The column is WIDENED to bigint (Aurora DSQL supports "
                    "an identity only on bigint) — lossless for the values, but check "
                    "anything that assumes a 4-byte id. And because each DSQL node draws "
                    "its own block of values from the cache, the key is no longer "
                    "gap-free or strictly increasing, which also spreads inserts instead of "
                    "concentrating them on one partition (DSQL stores rows in primary-key "
                    "order). " + MYSQL_IDENTITY_DIFFERENCES
                )
                recommendation = (
                    "Schema Conversion defaults to 'Server-generated (IDENTITY)' for this "
                    "table, and Full Load loads the source's own ids before advancing the "
                    "sequence past them and past the source's own counter (again at cut "
                    "over); check the insert idioms above in the application. Switch to "
                    "'Keep source PK' only if the application supplies the key itself — "
                    "that, like a 'Composite key', leaves the column a plain integer with "
                    "no generator."
                )
            elif single and not identity_strategy_applies(table):
                risk = (
                    f"The {declared} key from AUTO_INCREMENT column '{column}' is not an "
                    "integer, and an Aurora DSQL identity is (bigint), so Aurora DSQL will "
                    "NOT generate it: the APPLICATION must supply the value on every "
                    "insert — code that relied on the database generating it fails or "
                    "collides." + _MONOTONIC_KEY_NOTE
                )
                recommendation = (
                    "Supply the value from the application, or remodel the key as an "
                    "integer on the source before migrating it."
                )
            elif single:
                risk = (
                    f"The bigint unsigned key from AUTO_INCREMENT column '{column}' is "
                    "kept as numeric(20,0) to hold its whole range, so Aurora DSQL will NOT "
                    "generate it: an identity must be bigint. The APPLICATION must supply "
                    "the value on every insert — code that relied on the database "
                    "generating it fails or collides." + _MONOTONIC_KEY_NOTE
                )
                recommendation = (
                    "Decide at Schema Conversion who generates the key: keep it and supply "
                    "the value from the application, or choose 'Server-generated "
                    "(IDENTITY)' if every value fits a signed bigint (up to "
                    "9223372036854775807) — a larger one fails to load."
                )
            elif generated_key_is_integer(table):
                risk = (
                    f"The integer key from AUTO_INCREMENT column '{column}' converts "
                    "cleanly, but Aurora DSQL will NOT generate it: the column stays a "
                    "plain integer, so the APPLICATION must supply the value on every "
                    "insert — code that relied on the database generating it fails or "
                    "collides." + _MONOTONIC_KEY_NOTE
                )
                # Only name a strategy the picker OFFERS: its IDENTITY tile is rendered
                # only for a single-column key that IS the generated column.
                recommendation = (
                    "IDENTITY cannot be used for this table because its primary key is "
                    f"composite ({', '.join(table.primary_key)}) and a DSQL identity "
                    "applies to a single column, so the value must come from the "
                    "application — or add an identity to the column on the target after "
                    "apply, " + IDENTITY_FALLBACK_CAVEAT + "."
                )
            else:
                # A bigint unsigned (numeric(20,0) on the target) or a non-integer key: no
                # identity can be added to it later either (an identity is bigint, and
                # Aurora DSQL cannot change a column's type).
                risk = (
                    f"The {declared} key from AUTO_INCREMENT column '{column}' is part of "
                    f"a composite primary key ({', '.join(table.primary_key)}) and is not "
                    "converted to an integer Aurora DSQL could generate, so Aurora DSQL "
                    "will NOT generate it: the APPLICATION must supply the value on every "
                    "insert — code that relied on the database generating it fails or "
                    "collides." + _MONOTONIC_KEY_NOTE
                )
                recommendation = (
                    "Supply the value from the application: IDENTITY cannot be used for "
                    "this table (a DSQL identity is a single bigint column)."
                )
            findings.append(
                Finding(
                    object=ObjectKey(KIND_TABLE, table.name),
                    rule_id=self.rule_id,
                    classification=Classification.MANUAL,
                    risk=risk,
                    recommendation=recommendation
                    + " Optional, for throughput only: a UUID/random key spreads the "
                    "writes further.",
                    effort=EffortLevel.MEDIUM,
                    # Advice only where the key keeps generating; where nothing generates
                    # it, the inserts that leave it out fail after cut over -- a gap the
                    # table is graded for, not optional advice.
                    note_kind=(
                        ConversionNoteKind.RECOMMENDATION if keeps else ConversionNoteKind.LOSS
                    ),
                )
            )
        return findings


class NoPrimaryKeyRule(Rule):
    """Flag tables without a primary key: Aurora DSQL creates one (verified live), but this
    tool cannot migrate it -- Full Load reads by primary-key keyset and CDC applies by key."""

    rule_id = "NO_PRIMARY_KEY"

    def __init__(self, *, is_postgres: bool = False) -> None:
        """``is_postgres`` selects which column types Aurora DSQL cannot key."""
        self._is_postgres = is_postgres

    def evaluate(self, inventory: SourceInventory) -> list[Finding]:
        from dsql_migrator.core.converter import unkeyable_columns

        findings: list[Finding] = []
        for table in inventory.tables:
            if not table.primary_key:
                # A UNIQUE index whose columns are all NOT NULL already identifies a row:
                # the natural key to promote, named rather than a generic "add a UUID".
                # Not a partial one (unique only over the rows its WHERE matches: soft-
                # deleted rows may share the email), an expression one (reflected without
                # its expression, so its columns are not what is unique), nor one over a
                # column Aurora DSQL cannot key (bytea, json, interval: promoted, the table
                # would be refused at both steps).
                nullable = {c.name for c in table.columns if c.nullable}
                expression = set(table.expression_indexes)
                unkeyable = unkeyable_columns(table, is_postgres=self._is_postgres)
                candidates = [
                    f"{index.name} ({', '.join(index.columns)})"
                    for index in table.indexes
                    if index.unique
                    and index.columns
                    and not set(index.columns) & nullable
                    and not set(index.columns) & set(unkeyable)
                    and not (index.where or "").strip()
                    and index.name not in expression
                ]
                recommendation = (
                    f"Promote a unique key to the primary key on the source -- "
                    f"{', '.join(candidates[:3])} already identifies each row -- or add one "
                    "(e.g. a UUID/random key) before migrating the table."
                    if candidates
                    else "Add a primary key on the source (e.g. a UUID/random key) before "
                    "migrating the table."
                )
                findings.append(
                    Finding(
                        object=ObjectKey(KIND_TABLE, table.name),
                        rule_id=self.rule_id,
                        classification=Classification.UNSUPPORTED,
                        risk=(
                            "This table has no primary key. Aurora DSQL can create a table "
                            "without one, but this migrator cannot migrate it: Full Load "
                            "reads rows by primary-key keyset and CDC replicates by primary "
                            "key, so there is no unit to paginate or stable row identity."
                        ),
                        recommendation=recommendation,
                        effort=EffortLevel.MEDIUM,
                    )
                )
        return findings


class CaseInsensitiveCollationRule(Rule):
    """Flag tables with a case-insensitive (``*_ci``) collation."""

    rule_id = "CI_COLLATION"

    def evaluate(self, inventory: SourceInventory) -> list[Finding]:
        findings: list[Finding] = []
        for table in inventory.tables:
            ci_columns = [
                column.name
                for column in table.columns
                if _is_case_insensitive_collation(column.collation)
            ]
            if ci_columns:
                names = ", ".join(ci_columns)
                findings.append(
                    Finding(
                        object=ObjectKey(KIND_TABLE, table.name),
                        rule_id=self.rule_id,
                        classification=Classification.MANUAL,
                        risk=(
                            f"Case-insensitive collation on columns ({names}) "
                            "changes sorting and uniqueness under the DSQL 'C' "
                            "collation."
                        ),
                        recommendation=(
                            "Review sorting/uniqueness behavior and adjust "
                            "comparisons for the 'C' collation."
                        ),
                        effort=EffortLevel.MEDIUM,
                    )
                )
        return findings


class PartitionedTableRule(Rule):
    """Flag tables that use source-native partitioning (MySQL or PostgreSQL).

    The risk text is TAKEN FROM THE CONVERTER (``_partitioned_table_warning``) rather than
    written again here, because the two had drifted into giving the operator different
    answers about the same table: Evaluation said "Manual partitioning is not used by
    Aurora DSQL" and "Remove the manual partitioning", graded MANUAL/LOSS with MEDIUM
    effort, while Schema Conversion graded the identical fact a RECOMMENDATION with zero
    losses and a clean target DDL. The Evaluation text was also wrong twice over for a
    PostgreSQL source: it used MySQL vocabulary, and "remove the manual partitioning" is
    work the operator must NOT do -- this tool treats the source as read-only, and nothing
    has to be removed on the TARGET either (the converter emits no PARTITION BY and
    collapses the partitions into one table).
    """

    rule_id = "PARTITIONED_TABLE"

    def __init__(self, *, is_postgres: bool = False) -> None:
        """``is_postgres`` selects the engine-correct wording (declarative vs native)."""
        self._is_postgres = is_postgres

    def evaluate(self, inventory: SourceInventory) -> list[Finding]:
        from dsql_migrator.core.converter import _partitioned_table_warning

        findings: list[Finding] = []
        for table in inventory.tables:
            if table.partitioned:
                conversion_note = _partitioned_table_warning(
                    table, is_postgres=self._is_postgres
                )
                findings.append(
                    Finding(
                        object=ObjectKey(KIND_TABLE, table.name),
                        rule_id=self.rule_id,
                        classification=Classification.MANUAL,
                        risk=(
                            conversion_note.message
                            if conversion_note is not None
                            else "The source table is partitioned, which Aurora DSQL does "
                            "not have — it distributes rows automatically by primary key."
                        ),
                        recommendation=(
                            "No action is required to migrate it: Schema Conversion drops "
                            "the partitioning automatically and no data is lost (do NOT "
                            "change the source -- this tool only reads it). What needs a "
                            "decision is whatever depended on the partitions, as described "
                            "above. If you replicate with CDC, pause partition maintenance "
                            "until cut over, or plan to repair the table on the target: "
                            + (
                                "dropping, detaching or truncating a partition (a TRUNCATE "
                                "on a partition is not replicated at all) removes rows, and "
                                "attaching one that already holds rows adds them, with no "
                                "row-level change CDC can carry -- so Aurora DSQL keeps the "
                                "removed rows and lacks the attached ones."
                                if self._is_postgres
                                else "DROP or TRUNCATE PARTITION removes rows without a "
                                "row-level delete CDC can carry, so they stay on Aurora DSQL."
                            )
                        ),
                        effort=EffortLevel.MEDIUM,
                        # Advisory, matching the converter's own grading of the same fact:
                        # the conversion succeeds and the target DDL is valid, so this is
                        # review work to plan, not a defect blocking the migration.
                        note_kind=ConversionNoteKind.RECOMMENDATION,
                    )
                )
        return findings


class SpatialTypeRule(Rule):
    """Flag spatial columns: auto-substituted to bytea, but review is needed.

    MySQL spatial types have no native Aurora DSQL type. The converter does NOT
    block the table -- it substitutes each spatial column to ``bytea`` and keeps
    the raw WKB bytes (verified end-to-end through Full Load and CDC). But the
    spatial type, its operators, and spatial indexes are lost, so the column is
    flagged ``MANUAL`` for review rather than ``UNSUPPORTED`` (which would imply
    a redesign is required before the table can migrate at all).
    """

    rule_id = "SPATIAL_TYPE"

    def evaluate(self, inventory: SourceInventory) -> list[Finding]:
        findings: list[Finding] = []
        for table in inventory.tables:
            spatial = [
                f"{column.name} ({column.mysql_type})"
                for column in table.columns
                if _base_type(column.mysql_type) in _SPATIAL_TYPE_BASES
            ]
            if spatial:
                names = ", ".join(spatial)
                findings.append(
                    Finding(
                        object=ObjectKey(KIND_TABLE, table.name),
                        rule_id=self.rule_id,
                        classification=Classification.MANUAL,
                        risk=(
                            f"Spatial columns ({names}) have no native Aurora DSQL "
                            "type; they are auto-converted to bytea (raw WKB bytes "
                            "preserved), but spatial operators and spatial indexes "
                            "are not available on the target."
                        ),
                        recommendation=(
                            "Confirm raw WKB in a bytea column is sufficient; if "
                            "spatial queries/indexes are needed, handle them in the "
                            "application or a spatial service (e.g. Amazon "
                            "OpenSearch Service)."
                        ),
                        effort=EffortLevel.MEDIUM,
                    )
                )
        return findings


def _decimal_precision(mysql_type: str) -> Optional[int]:
    """Return the declared precision of a DECIMAL/NUMERIC type, or ``None``."""
    match = _DECIMAL_PRECISION_RE.search(mysql_type)
    return int(match.group(1)) if match else None


class TooManyColumnsRule(Rule):
    """Flag tables that exceed the DSQL per-table column limit."""

    rule_id = "TOO_MANY_COLUMNS"

    def evaluate(self, inventory: SourceInventory) -> list[Finding]:
        findings: list[Finding] = []
        for table in inventory.tables:
            count = len(table.columns)
            if count > _MAX_COLUMNS_PER_TABLE:
                findings.append(
                    Finding(
                        object=ObjectKey(KIND_TABLE, table.name),
                        rule_id=self.rule_id,
                        classification=Classification.UNSUPPORTED,
                        risk=(
                            f"The table has {count} columns; Aurora DSQL allows at "
                            f"most {_MAX_COLUMNS_PER_TABLE} columns per table."
                        ),
                        recommendation=(
                            "Reduce the column count (drop/merge columns) or split "
                            "the table vertically before migrating."
                        ),
                        effort=EffortLevel.SIGNIFICANT,
                    )
                )
        return findings


class TooManyIndexesRule(Rule):
    """Flag tables that exceed the DSQL per-table index limit.

    Caught here, at planning time, so the operator chooses which indexes to keep rather
    than the cut-off: Schema Conversion keeps the first 23 secondary indexes and omits the
    rest, because their ``CREATE INDEX ASYNC`` would fail wherever the indexes are created
    -- on the empty table at Schema Conversion's apply, again on the empty recreated table
    before a Drop & reload loads it, and after the data only for an index the Full Load
    did not get to before the rows (e.g. on a table it recreates partway through). No
    re-run changes that (the limit is not transient).

    The budget is compared against SECONDARY indexes only: every table the tool migrates
    has a primary key (the tool requires one: Full Load pages by it, CDC applies by it)
    and its index counts toward the 24, leaving 23 for the source's reflected indexes
    (which exclude the PK).
    """

    rule_id = "TOO_MANY_INDEXES"

    def __init__(self, *, is_postgres: bool = False) -> None:
        """``is_postgres`` selects which indexes the conversion can emit (see evaluate)."""
        self._is_postgres = is_postgres

    def evaluate(self, inventory: SourceInventory) -> list[Finding]:
        # Count what Schema Conversion can actually create (``_emittable_secondary_indexes``,
        # the filter its own budget note uses): an index over a bytea column, or over more
        # than 8 columns, is skipped and reported for that reason, so counting it here
        # claimed a budget overflow -- and a number of kept indexes -- that the generated
        # DDL never had.
        from dsql_migrator.core.converter import _emittable_secondary_indexes

        findings: list[Finding] = []
        for table in inventory.tables:
            count = len(
                _emittable_secondary_indexes(table, is_postgres=self._is_postgres)
            )
            if count <= _MAX_SECONDARY_INDEXES_PER_TABLE:
                continue
            findings.append(
                Finding(
                    object=ObjectKey(KIND_TABLE, table.name),
                    rule_id=self.rule_id,
                    classification=Classification.MANUAL,
                    # The outcome, not a failure that this tool's own pipeline makes
                    # impossible. Since v0.1.433 Schema Conversion truncates the index
                    # list at the budget and names what it dropped, so error 54000 never
                    # fires -- but this text was left predicting it, telling the operator
                    # to prepare for a post-load failure and a re-run decision when the
                    # real result is a target that loads cleanly with specific indexes
                    # silently absent. Opposite outcomes from the two steps, and the
                    # quieter one is the one that actually happens.
                    risk=(
                        f"The table has {count} secondary indexes Aurora DSQL can create; "
                        f"with its primary key that is {count + 1} against Aurora DSQL's "
                        "limit of "
                        f"{_MAX_INDEXES_PER_TABLE} indexes per table. Schema Conversion "
                        "therefore OMITS the over-budget indexes from the applied script "
                        f"(it names them) and keeps {_MAX_SECONDARY_INDEXES_PER_TABLE}, "
                        "because emitting them would fail with error 54000 \"more than "
                        f"{_MAX_INDEXES_PER_TABLE} indexes per table are not allowed\" "
                        "wherever the indexes are created, normally on the empty table "
                        "at Schema Conversion's apply or before a Drop & reload loads its "
                        "rows. So the load SUCCEEDS and the target is left missing those "
                        "indexes -- queries relying on them fall back to scans."
                    ),
                    recommendation=(
                        "Choose which indexes to keep rather than letting the cut-off "
                        f"choose: drop the ones you no longer need so at most "
                        f"{_MAX_SECONDARY_INDEXES_PER_TABLE} secondary indexes remain "
                        "(unused or redundant indexes are common — review the source's "
                        "index usage), or split the table. Decide before generating the "
                        "DDL: re-running Full Load will not clear this, since the limit is "
                        "not transient, and Schema Conversion's own warning lists exactly "
                        "which indexes it left out."
                    ),
                    effort=EffortLevel.MEDIUM,
                )
            )
        return findings


class TooManyKeyColumnsRule(Rule):
    """Flag primary keys / secondary indexes that span more than 8 columns.

    Aurora DSQL caps a key at 8 columns (error 54011 "more than 8 column keys in an
    index are not supported"); MySQL allows 16, so a 9..16-column key migrates from a
    perfectly valid source. The two cases end differently, which is why both are
    reported on one finding but described separately:

    - a **primary key** over 8 columns fails when the table DDL is applied, so
      nothing loads at all -- UNSUPPORTED, the table cannot migrate as-is;
    - a **secondary index** over 8 columns would fail its ``CREATE INDEX ASYNC``
      wherever the index is created -- on the empty table at Schema Conversion's
      apply, before a Drop & reload loads the recreated table, or after the data for
      an index the Full Load did not get to before the rows (e.g. on a table it
      recreates partway through) -- so the converter leaves it out and the data lands
      without it, the reason this belongs at planning time rather than in the apply
      log.

    Classified by the worst case present: UNSUPPORTED when the primary key itself
    is over the limit (no data can land), MANUAL when only secondary indexes are
    (the data lands; those indexes do not).
    """

    rule_id = "TOO_MANY_KEY_COLUMNS"

    def evaluate(self, inventory: SourceInventory) -> list[Finding]:
        findings: list[Finding] = []
        for table in inventory.tables:
            pk_columns = len(table.primary_key)
            pk_over = pk_columns > _MAX_KEY_COLUMNS
            wide_indexes = [
                (index.name, len(index.columns))
                for index in table.indexes
                if len(index.columns) > _MAX_KEY_COLUMNS
            ]
            if not pk_over and not wide_indexes:
                continue

            risk_parts: list[str] = []
            fix_parts: list[str] = []
            if pk_over:
                risk_parts.append(
                    f"The primary key spans {pk_columns} columns "
                    f"({', '.join(table.primary_key)})"
                )
                fix_parts.append(
                    "narrow the primary key to at most "
                    f"{_MAX_KEY_COLUMNS} columns (the trailing columns are rarely "
                    "needed for uniqueness -- move them to a secondary index)"
                )
            if wide_indexes:
                listed = ", ".join(
                    f"{name} ({count} columns)" for name, count in wide_indexes
                )
                risk_parts.append(
                    f"{len(wide_indexes)} secondary "
                    f"{'index' if len(wide_indexes) == 1 else 'indexes'} span more "
                    f"than {_MAX_KEY_COLUMNS} columns: {listed}"
                )
                fix_parts.append(
                    f"trim each wide index to at most {_MAX_KEY_COLUMNS} columns, "
                    "keeping the most selective ones leftmost"
                )

            when = []
            if pk_over:
                when.append(
                    "The primary key is rejected when the table DDL is applied, so "
                    "the table -- and its data -- never migrates"
                )
            if wide_indexes:
                when.append(
                    "A wide secondary index is left out of the converted DDL (its CREATE "
                    "INDEX ASYNC would fail with that error wherever the index is created, "
                    "normally on the empty table at Schema Conversion's apply), so queries "
                    "relying on it fall back to a scan, and a UNIQUE one's uniqueness is "
                    "not enforced"
                )

            findings.append(
                Finding(
                    object=ObjectKey(KIND_TABLE, table.name),
                    rule_id=self.rule_id,
                    classification=(
                        Classification.UNSUPPORTED if pk_over else Classification.MANUAL
                    ),
                    risk=(
                        f"{'; '.join(risk_parts)}. Aurora DSQL allows at most "
                        f"{_MAX_KEY_COLUMNS} columns in a primary key or secondary "
                        "index (error 54011 "
                        f'"more than {_MAX_KEY_COLUMNS} column keys in an index are not '
                        'supported"). '
                        f"{'. '.join(when)}."
                    ),
                    recommendation=(
                        f"Before converting, {' and '.join(fix_parts)}. Decide now: "
                        "re-running the migration will not clear this, since the limit "
                        "is not transient."
                    ),
                    effort=(
                        EffortLevel.SIGNIFICANT if pk_over else EffortLevel.MEDIUM
                    ),
                )
            )
        return findings


class ByteaKeyRule(Rule):
    """Flag a primary key or secondary index over a column that converts to ``bytea``.

    Aurora DSQL cannot index ``bytea`` ("datatype bytea is not supported in a key"), so a
    primary key over a BINARY/VARBINARY/BLOB column (a PostgreSQL ``bytea`` one, for a PG
    source) makes the generated CREATE TABLE REJECTED, and a secondary index over one is
    not created -- a UNIQUE one then stops enforcing uniqueness. Evaluation used to read
    these tables AUTO ("No DSQL compatibility issues") with a 100 'Ready' score while the
    very next step graded the same table UNSUPPORTED; the common MySQL key of a
    ``UUID_TO_BIN()`` value in ``BINARY(16)`` is exactly this case, and the one with a fix
    in Schema Conversion: a uuid holds the same 16 bytes.

    The detection and the risk text are the converter's own (``bytea_key_parts`` and
    ``_bytea_key_warning`` / ``_pg_bytea_key_warning``), the :class:`PartitionedTableRule`
    pattern, so the two steps cannot disagree about the same table.
    """

    rule_id = "BYTEA_KEY"

    def __init__(self, *, is_postgres: bool = False) -> None:
        """``is_postgres`` selects the PostgreSQL detection (genuine ``bytea`` only)."""
        self._is_postgres = is_postgres

    def evaluate(self, inventory: SourceInventory) -> list[Finding]:
        from dsql_migrator.core.converter import (
            _bytea_key_warning,
            _pg_bytea_key_warning,
            bytea_key_parts,
            uuid_length_condition,
            uuid_sized_key_columns,
        )

        note_for = _pg_bytea_key_warning if self._is_postgres else _bytea_key_warning
        findings: list[Finding] = []
        for table in inventory.tables:
            note = note_for(table)
            if note is None:
                continue
            pk_bytea, _indexes, unique_bytea = bytea_key_parts(
                table, is_postgres=self._is_postgres
            )
            uuid_keys, uuid_indexed = (
                ([], []) if self._is_postgres else uuid_sized_key_columns(table)
            )
            if pk_bytea and pk_bytea == uuid_keys:
                recommendation = (
                    f"In Schema Conversion, change {', '.join(uuid_keys)} to uuid in the target "
                    "DDL, and every column that references it (a foreign key needs one type on "
                    "both sides). The source does not change. The application then reads and "
                    "writes the text of the uuid instead of 16 bytes."
                    + uuid_length_condition(table, uuid_keys)
                )
                effort = EffortLevel.MEDIUM
            elif pk_bytea:
                recommendation = (
                    "Plan a re-key before migrating: no conversion option changes a bytea "
                    "key, so this table cannot be created on Aurora DSQL as it is. Give it "
                    "a key DSQL can index on the source (for example the UUID as text, or "
                    "the hash as its hex string), and update the foreign keys that "
                    "reference it."
                )
                effort = EffortLevel.SIGNIFICANT
            else:
                recommendation = (
                    "Decide whether the target needs these indexes: a non-unique one can "
                    "simply be left out (those queries scan instead), or replaced after the "
                    "load by an index on an indexable form of the value, such as its hex "
                    "text."
                )
                if unique_bytea:
                    recommendation += (
                        " A UNIQUE one must be enforced another way (in the application, "
                        "or by a UNIQUE index on such a derived value), or the target "
                        "accepts duplicates."
                    )
                if uuid_indexed:
                    recommendation += (
                        f" {', '.join(uuid_indexed)} can have an index as a uuid: change the "
                        "type in Schema Conversion (with that of the key it references, if it "
                        "does), then add the index to the target DDL."
                        + uuid_length_condition(table, uuid_indexed)
                    )
                effort = EffortLevel.MEDIUM if unique_bytea else EffortLevel.SIMPLE
            findings.append(
                Finding(
                    object=ObjectKey(KIND_TABLE, table.name),
                    rule_id=self.rule_id,
                    classification=note.classification,
                    risk=note.message,
                    recommendation=recommendation,
                    effort=effort,
                )
            )
        return findings


class IdentifierLengthRule(Rule):
    """Flag identifiers PostgreSQL/Aurora DSQL truncate to 63 bytes.

    MySQL allows 64 characters (more bytes in UTF-8); Aurora DSQL silently truncates to 63
    BYTES. Two column names that share their first 63 bytes collide and the CREATE TABLE is
    REJECTED (UNSUPPORTED); a longer name that does not collide just migrates shortened
    (advice). Graded by the converter's own ``_identifier_length_warning``, which Schema
    Conversion shows on the same table.
    """

    rule_id = "IDENTIFIER_LENGTH"

    def evaluate(self, inventory: SourceInventory) -> list[Finding]:
        from dsql_migrator.core.converter import (
            IDENTIFIER_COLLISION_REMEDY,
            IDENTIFIER_LENGTH_CDC_REMEDY,
            _identifier_length_warning,
            index_renames,
        )

        # The index names Schema Conversion emits (a colliding index is renamed).
        renames = index_renames(inventory)
        findings: list[Finding] = []
        for table in inventory.tables:
            note = _identifier_length_warning(table, index_names=renames.get(table.name))
            if note is None:
                continue
            collides = note.classification is Classification.UNSUPPORTED
            findings.append(
                Finding(
                    object=ObjectKey(KIND_TABLE, table.name),
                    rule_id=self.rule_id,
                    classification=note.classification,
                    risk=note.message,
                    recommendation=(
                        IDENTIFIER_COLLISION_REMEDY
                        if collides
                        # A long database, table or column name: Start CDC refuses the table.
                        else IDENTIFIER_LENGTH_CDC_REMEDY
                        + " With Full load only, shorten them only if they must match "
                        "exactly on the target."
                        if IDENTIFIER_LENGTH_CDC_REMEDY in note.message
                        else "Optional: shorten the names on the source if they must match "
                        "exactly on the target."
                    ),
                    effort=EffortLevel.MEDIUM if collides else EffortLevel.SIMPLE,
                    note_kind=note.kind,
                )
            )
        return findings


class NameCollisionRule(Rule):
    """Report names that tables, views and indexes would share in their target schema.

    Aurora DSQL keeps a schema's tables, views and indexes in one namespace (names cut to 63
    bytes), while MySQL scopes an index name to its table. Schema Conversion renames the
    colliding indexes itself (:func:`~dsql_migrator.core.converter.index_renames`), so an
    index collision -- the auto-named foreign-key index ``user_id`` on every child table, an
    index named after another table -- is advice (RECOMMENDATION): every index and table is
    still created. What no rename can fix is two tables or views whose names agree in their
    first 63 bytes: only one can exist and the other's rows would land in it (UNSUPPORTED,
    shorten the names on the source). Detection is the converter's own, which Schema
    Conversion reports on the same objects.
    """

    rule_id = "NAME_COLLISION"

    def __init__(self, *, is_postgres: bool = False) -> None:
        """``is_postgres`` selects which indexes the conversion emits (and so can collide)."""
        self._is_postgres = is_postgres

    def evaluate(self, inventory: SourceInventory) -> list[Finding]:
        from dsql_migrator.core.converter import (
            INDEX_RENAME_ADVICE,
            index_rename_detail,
            index_renames,
            name_collision_detail,
            name_collision_remedy,
            name_collisions,
            relation_collisions,
        )

        collisions = name_collisions(inventory, is_postgres=self._is_postgres)
        renames = index_renames(inventory, is_postgres=self._is_postgres)
        findings: list[Finding] = []
        objects = [(KIND_TABLE, table.name) for table in inventory.tables] + [
            (KIND_VIEW, view.name) for view in inventory.views
        ]
        for kind, name in objects:
            hits = collisions.get(name) or []
            clashes = relation_collisions(hits)
            if clashes:
                findings.append(
                    Finding(
                        object=ObjectKey(kind, name),
                        rule_id=self.rule_id,
                        classification=Classification.UNSUPPORTED,
                        risk=name_collision_detail(name, clashes),
                        recommendation=name_collision_remedy(clashes),
                        effort=EffortLevel.MEDIUM,
                    )
                )
            if kind == KIND_TABLE and name in renames:
                findings.append(
                    Finding(
                        object=ObjectKey(kind, name),
                        rule_id=self.rule_id,
                        classification=Classification.MANUAL,
                        risk=index_rename_detail(name, renames[name], hits),
                        recommendation=INDEX_RENAME_ADVICE,
                        note_kind=ConversionNoteKind.RECOMMENDATION,
                    )
                )
        return findings


# Two or more columns that can each hold up to their own limit can, together, exceed the
# row limit -- which the per-column SOURCE_VALUE_SIZE probe cannot see.
OVERSIZED_ROW_SENTENCE = (
    " Together they can also exceed Aurora DSQL's 2 MiB row limit (maximum row size "
    "exceeded) while each value fits its own limit, which the per-column size probe cannot "
    "see: check the combined size of the widest rows before loading."
)


class OversizedLobRule(Rule):
    """Flag columns whose MySQL LOB/TEXT or JSON type can exceed the DSQL 1 MiB limit."""

    rule_id = "OVERSIZED_LOB"

    def evaluate(self, inventory: SourceInventory) -> list[Finding]:
        findings: list[Finding] = []
        for table in inventory.tables:
            columns = [
                column.name
                for column in table.columns
                if _base_type(column.mysql_type) in _OVERSIZED_LOB_BASES
            ]
            if columns:
                names = ", ".join(columns)
                findings.append(
                    Finding(
                        object=ObjectKey(KIND_TABLE, table.name),
                        rule_id=self.rule_id,
                        classification=Classification.MANUAL,
                        # The dead letter is per row only while the change event still
                        # fits the Kafka producer limit (MaxMessageBytes, 4 MiB by default
                        # in deploy/cdc-stack). A larger event fails the single-task source
                        # connector (it sets no errors.tolerance), which stops capture for
                        # every table. binlog_row_image=FULL (a CDC prerequisite) puts the
                        # value in both images of an UPDATE, so a ~2 MiB document is enough.
                        risk=(
                            f"Columns ({names}) use a large MySQL LOB/TEXT or JSON type "
                            "whose values can exceed the Aurora DSQL 1 MiB per-value "
                            "limit. An oversized value cannot be stored: the row is "
                            "quarantined during Full Load or dead-lettered during CDC, "
                            "and reloading cannot fix it. A change event larger than "
                            "the CDC message limit (4 MiB by default; an UPDATE carries "
                            "the value twice) is not dead-lettered: it stops CDC for "
                            "every table until the column is excluded at capture."
                            + (OVERSIZED_ROW_SENTENCE if len(columns) > 1 else "")
                        ),
                        # "Confirm no value exceeds 1 MiB" was homework the tool can now
                        # do: the Data Migration prerequisite checks probe each column
                        # (PrerequisiteCheckId.SOURCE_VALUE_SIZE). The PG sibling was
                        # pointed at it in v0.1.531; this is the MySQL half.
                        recommendation=(
                            "Run the Data Migration prerequisite checks: they probe each "
                            "column and report whether a value ALREADY exceeds that "
                            "column's limit. If one does, move the content to external "
                            "storage (e.g. Amazon S3) and store a reference instead, or "
                            "exclude the column on the Data Migration step. For a TEXT "
                            "family or JSON column the limit applies to the COMPRESSED "
                            "size (outside a key), so a highly compressible value may "
                            "still fit; a BLOB family column becomes bytea, which Aurora "
                            "DSQL does not compress."
                        ),
                        effort=EffortLevel.MEDIUM,
                    )
                )
        return findings


class DecimalPrecisionRule(Rule):
    """Flag DECIMAL/NUMERIC columns whose precision exceeds the DSQL maximum."""

    rule_id = "NUMERIC_PRECISION"

    def evaluate(self, inventory: SourceInventory) -> list[Finding]:
        findings: list[Finding] = []
        for table in inventory.tables:
            over = [
                f"{column.name} ({column.mysql_type})"
                for column in table.columns
                if _base_type(column.mysql_type) in _DECIMAL_BASES
                and (precision := _decimal_precision(column.mysql_type)) is not None
                and precision > _MAX_NUMERIC_PRECISION
            ]
            if over:
                names = ", ".join(over)
                findings.append(
                    Finding(
                        object=ObjectKey(KIND_TABLE, table.name),
                        rule_id=self.rule_id,
                        classification=Classification.UNSUPPORTED,
                        risk=(
                            f"Columns ({names}) exceed the Aurora DSQL numeric "
                            f"maximum precision of {_MAX_NUMERIC_PRECISION} digits, "
                            "so the value cannot be stored without loss."
                        ),
                        recommendation=(
                            f"Reduce the precision to {_MAX_NUMERIC_PRECISION} digits "
                            "or fewer, or store "
                            "the value as text if full precision must be kept."
                        ),
                        effort=EffortLevel.MEDIUM,
                    )
                )
        return findings


class EnumSetRule(Rule):
    """Flag ENUM/SET columns (no native DSQL type; mapped to text)."""

    rule_id = "ENUM_SET_TYPE"

    def evaluate(self, inventory: SourceInventory) -> list[Finding]:
        findings: list[Finding] = []
        for table in inventory.tables:
            enums, sets = [], []
            for column in table.columns:
                base = _base_type(column.mysql_type)
                if base not in _ENUM_SET_BASES:
                    continue
                (enums if base == "enum" else sets).append(column.name)
            if not (enums or sets):
                continue
            # ENUM and SET are NOT the same problem, and merging them stated a loss the
            # converter does not have. For an ENUM the converter emits
            # ``TEXT CHECK (col IN (...))``, so the allowed values ARE preserved -- the
            # user manual documents exactly that mapping in all three languages and names
            # ORDERING as the loss. The old text told the operator to "Re-enforce the
            # allowed values in the application layer" at effort=SIMPLE, i.e. it budgeted
            # work Schema Conversion had already done, and never mentioned ordering; the
            # column that genuinely loses its domain (SET, whose multi-value combinations
            # get no CHECK) was described under the same sentence as the same problem.
            # The hedge "(or with a CHECK constraint if supported)" also equivocated about
            # a feature DSQL supports and this tool already relies on.
            risks, remedies = [], []
            if enums:
                risks.append(
                    f"ENUM column(s) {', '.join(enums)} are mapped to text with a "
                    "generated CHECK (col IN (...)), so the ALLOWED VALUES are kept; "
                    "what is lost is ENUM ORDERING -- comparisons and ORDER BY follow "
                    "text collation, not the declaration order -- and MySQL's empty-string "
                    "sentinel for an invalid value would now violate that CHECK"
                )
                remedies.append(
                    "For the ENUM column(s), review any comparison or ORDER BY that "
                    "relied on the declaration order (store an explicit sort key if it "
                    "matters); no application-side value check is needed."
                )
            if sets:
                risks.append(
                    f"SET column(s) {', '.join(sets)} are mapped to text as the "
                    "comma-joined value with NO CHECK, so both the allowed-value set and "
                    "the multi-value semantics are lost"
                )
                remedies.append(
                    "For the SET column(s), enforce the allowed values and the "
                    "multi-value semantics in the application (or remodel to a child "
                    "table or a jsonb array)."
                )
            findings.append(
                Finding(
                    object=ObjectKey(KIND_TABLE, table.name),
                    rule_id=self.rule_id,
                    classification=Classification.MANUAL,
                    risk=(
                        "Aurora DSQL has no ENUM or SET type: " + "; ".join(risks) + "."
                    ),
                    recommendation=" ".join(remedies),
                    effort=EffortLevel.SIMPLE,
                )
            )
        return findings


class TinyIntBooleanRule(Rule):
    """Flag TINYINT(1)/BOOL columns (mapped to boolean by convention).

    The converter maps ``TINYINT(1)`` to Aurora DSQL ``boolean`` (MySQL's boolean
    convention). A stored value outside ``{0, 1}`` has no boolean representation
    and aborts Full Load, so the column needs review -- ``MANUAL``, matching the
    converter's own classification, not a silent AUTO verdict.
    """

    rule_id = "TINYINT_BOOLEAN"

    def evaluate(self, inventory: SourceInventory) -> list[Finding]:
        from dsql_migrator.core.converter import default_bigint_columns

        findings: list[Finding] = []
        # A tinyint(1) key the default conversion makes a bigint identity is no boolean, and
        # neither is a column that references one.
        bigint = default_bigint_columns(inventory.tables)
        for table in inventory.tables:
            columns = [
                column.name
                for column in table.columns
                if _is_tinyint_one(column.mysql_type)
                and column.name not in bigint.get(table.name, ())
            ]
            if columns:
                names = ", ".join(columns)
                findings.append(
                    Finding(
                        object=ObjectKey(KIND_TABLE, table.name),
                        rule_id=self.rule_id,
                        classification=Classification.MANUAL,
                        risk=(
                            f"Columns ({names}) are MySQL TINYINT(1) (the BOOL "
                            "convention), mapped to Aurora DSQL boolean; a value "
                            "outside 0/1 has no boolean representation and fails "
                            "the load."
                        ),
                        recommendation=(
                            "Confirm every value is 0 or 1, or migrate the column "
                            "as a small integer instead of boolean."
                        ),
                        effort=EffortLevel.MEDIUM,
                    )
                )
        return findings


class BitTypeRule(Rule):
    """Flag BIT(n) columns (no DSQL bit type; mapped to a sized integer)."""

    rule_id = "BIT_TYPE"

    def evaluate(self, inventory: SourceInventory) -> list[Finding]:
        findings: list[Finding] = []
        for table in inventory.tables:
            columns = [
                column.name
                for column in table.columns
                if _base_type(column.mysql_type) == "bit"
            ]
            if columns:
                names = ", ".join(columns)
                findings.append(
                    Finding(
                        object=ObjectKey(KIND_TABLE, table.name),
                        rule_id=self.rule_id,
                        classification=Classification.MANUAL,
                        risk=(
                            f"Columns ({names}) use MySQL BIT, which Aurora DSQL "
                            "does not support; the value is mapped to the smallest "
                            "integer that holds the bits, so bit-string semantics "
                            "and operators are not preserved."
                        ),
                        recommendation=(
                            "Adjust application code that relied on bit-string "
                            "behavior to work with the integer value."
                        ),
                        effort=EffortLevel.SIMPLE,
                    )
                )
        return findings


class YearTypeRule(Rule):
    """Flag YEAR columns (no DSQL YEAR type; mapped to a smallint year)."""

    rule_id = "YEAR_TYPE"

    def evaluate(self, inventory: SourceInventory) -> list[Finding]:
        findings: list[Finding] = []
        for table in inventory.tables:
            columns = [
                column.name
                for column in table.columns
                if _base_type(column.mysql_type) == "year"
            ]
            if columns:
                names = ", ".join(columns)
                findings.append(
                    Finding(
                        object=ObjectKey(KIND_TABLE, table.name),
                        rule_id=self.rule_id,
                        classification=Classification.MANUAL,
                        risk=(
                            f"Columns ({names}) use MySQL YEAR, which Aurora DSQL "
                            "does not support; the value is mapped to a smallint "
                            "integer year, so YEAR's display formatting and type "
                            "semantics are not preserved."
                        ),
                        recommendation=(
                            "Treat the column as an integer year in the "
                            "application."
                        ),
                        effort=EffortLevel.SIMPLE,
                    )
                )
        return findings


class ConversionWarningRule(Rule):
    """A Step 1 finding that IS a Schema Conversion warning: the converter's own helper
    decides and words it, so the two steps cannot grade or describe the table differently
    (the reverse direction the Evaluation/conversion parity test checks). ``warning`` names
    the converter helper; it is resolved lazily because the converter imports this module."""

    def __init__(
        self, rule_id: str, warning: str, recommendation: str, effort: EffortLevel
    ) -> None:
        self.rule_id = rule_id
        self._warning = warning
        self._recommendation = recommendation
        self._effort = effort

    def evaluate(self, inventory: SourceInventory) -> list[Finding]:
        from dsql_migrator.core import converter

        helper = getattr(converter, self._warning)
        findings: list[Finding] = []
        for table in inventory.tables:
            warning = helper(table)
            if warning is None:
                continue
            findings.append(
                Finding(
                    object=ObjectKey(KIND_TABLE, table.name),
                    rule_id=self.rule_id,
                    classification=warning.classification,
                    risk=warning.message,
                    recommendation=self._recommendation,
                    effort=self._effort,
                    # Advice where the conversion says so (a harmless index method change),
                    # a gap otherwise: graded the way the conversion files it.
                    note_kind=warning.kind,
                )
            )
        return findings


def expression_index_rule() -> ConversionWarningRule:
    """Expression indexes (MySQL functional, PostgreSQL expression), which the conversion
    does not carry (EXPRESSION_INDEX)."""
    return ConversionWarningRule(
        "EXPRESSION_INDEX",
        "_expression_index_warning",
        "Recreate the index on Aurora DSQL after the load as an expression index "
        "(CREATE INDEX ASYNC ... ((expression))), which Aurora DSQL supports.",
        EffortLevel.SIMPLE,
    )


def pg_index_not_preserved_rule() -> ConversionWarningRule:
    """PostgreSQL non-btree indexes, and partial ones whose predicate reads a re-typed
    column (PG_INDEX_NOT_PRESERVED)."""
    return ConversionWarningRule(
        "PG_INDEX_NOT_PRESERVED",
        "_pg_partial_or_nonbtree_index_warning",
        "After apply, re-create a partial index the conversion could not carry with a "
        "predicate over the column's new type; for a non-btree index, move that search "
        "outside the database or redesign the query.",
        EffortLevel.MEDIUM,
    )


_DEFAULT_DROPPED_ADVICE = (
    "Before cut over, have the application supply these values, or add an equivalent "
    "default with ALTER TABLE ... ALTER COLUMN ... SET DEFAULT after apply; a NOT NULL "
    "column without its default rejects every INSERT that omits it."
)


def default_dropped_rule(*, is_postgres: bool = False) -> ConversionWarningRule:
    """Column DEFAULTs Schema Conversion cannot carry (DEFAULT_DROPPED): a MySQL zero date
    or an expression with no equivalent, a PostgreSQL default calling a function the target
    lacks or casting to a type it lacks -- the converter's own decision and words."""
    return ConversionWarningRule(
        "DEFAULT_DROPPED",
        "_pg_dropped_default_warning" if is_postgres else "_mysql_dropped_default_warning",
        _DEFAULT_DROPPED_ADVICE,
        EffortLevel.SIMPLE,
    )


def pg_unindexable_column_rule() -> ConversionWarningRule:
    """Keys and indexes over PostgreSQL json/jsonb/interval/timetz columns, which Aurora
    DSQL cannot index (PG_UNINDEXABLE_COLUMN)."""
    return ConversionWarningRule(
        "PG_UNINDEXABLE_COLUMN",
        "_pg_unindexable_column_warning",
        "Give a table keyed on such a column a key of indexable columns before applying; "
        "for an index, index the looked-up value instead with an expression index after "
        "the load, and enforce a UNIQUE one's rule in the application meanwhile.",
        EffortLevel.MEDIUM,
    )


def pg_exclusion_constraint_rule() -> ConversionWarningRule:
    """PostgreSQL EXCLUDE constraints, which Aurora DSQL rejects, so the rule is not
    enforced after cut over (PG_EXCLUSION_CONSTRAINT, G151)."""
    return ConversionWarningRule(
        "PG_EXCLUSION_CONSTRAINT",
        "_pg_exclusion_constraint_warning",
        "Before cut over, enforce each rule above in the application -- the transaction "
        "that writes a row checks for a conflicting one, and concurrent writers of the same "
        "scope also update one shared row, so Aurora DSQL's optimistic concurrency fails one "
        "of them (40001) instead of letting both pass the check -- or change the design so "
        "the rule becomes a unique key.",
        EffortLevel.MEDIUM,
    )


def pg_temporal_key_rule() -> ConversionWarningRule:
    """PostgreSQL 18 keys declared WITHOUT OVERLAPS, created as ordinary keys, so their
    no-overlap rule is not enforced after cut over (PG_TEMPORAL_KEY, G151)."""
    return ConversionWarningRule(
        "PG_TEMPORAL_KEY",
        "_pg_temporal_key_warning",
        "Before cut over, enforce the no-overlap rule in the application -- the transaction "
        "that writes a period checks for an overlapping one of the same key, and concurrent "
        "writers of that key also update one shared row, so Aurora DSQL's optimistic "
        "concurrency fails one of them (40001) -- or change the design.",
        EffortLevel.MEDIUM,
    )


def pg_deferrable_key_rule() -> ConversionWarningRule:
    """PostgreSQL PRIMARY KEY / UNIQUE constraints declared DEFERRABLE, created as ordinary
    keys that Aurora DSQL checks immediately (PG_DEFERRABLE_KEY, G152)."""
    return ConversionWarningRule(
        "PG_DEFERRABLE_KEY",
        "_pg_deferrable_key_warning",
        "Before cut over, find the writes that rely on the deferred check -- a transaction "
        "or a multi-row UPDATE that swaps or renumbers key values -- and change them so no "
        "two rows hold the same key value at any point (move one row to a free value first), "
        "or change the design. If the primary key is DEFERRABLE, you replicate with CDC and the "
        "table's REPLICA IDENTITY is DEFAULT, re-create it NOT DEFERRABLE on the source, or set "
        "the table REPLICA IDENTITY FULL, before the CDC prerequisite check runs.",
        EffortLevel.SIMPLE,
    )


def pg_not_enforced_foreign_key_rule() -> ConversionWarningRule:
    """PostgreSQL 18 foreign keys declared NOT ENFORCED, which Schema Conversion does not
    create (PG_FK_NOT_ENFORCED, G152): advice, the target does not check them either."""
    return ConversionWarningRule(
        "PG_FK_NOT_ENFORCED",
        "_pg_not_enforced_foreign_key_warning",
        "No action needed: the target behaves as the source does. To have Aurora DSQL "
        "enforce such a key after all (not one declared with PERIOD, which Aurora DSQL has no "
        "form of), add its ALTER TABLE ... ADD CONSTRAINT ... FOREIGN KEY ... NOT VALID to the "
        "table's target script in Schema Conversion: it is then added and validated with the "
        "other foreign keys, and its rows must satisfy it.",
        EffortLevel.SIMPLE,
    )


def pg_period_foreign_key_rule() -> ConversionWarningRule:
    """PostgreSQL 18 foreign keys declared with PERIOD, which Schema Conversion does not
    create, so their rule is not enforced after cut over (PG_FK_PERIOD, G163)."""
    return ConversionWarningRule(
        "PG_FK_PERIOD",
        "_pg_period_foreign_key_warning",
        "Before cut over, enforce the rule in the application -- the transaction that writes "
        "a child row checks that the referenced key's periods cover its period, one that "
        "shortens or deletes a parent period checks the child rows, and concurrent writers "
        "of the same key also update one shared row, so Aurora DSQL's optimistic "
        "concurrency fails one of them (40001) -- or change the design.",
        EffortLevel.MEDIUM,
    )


def pg_not_null_not_valid_rule() -> ConversionWarningRule:
    """PostgreSQL 18 columns whose NOT NULL was added NOT VALID, created without NOT NULL
    because rows may still hold NULL (PG_NOT_NULL_NOT_VALID, G167)."""
    return ConversionWarningRule(
        "PG_NOT_NULL_NOT_VALID",
        "_pg_not_null_not_valid_warning",
        "To keep the rule, give those rows a value and run ALTER TABLE ... VALIDATE "
        "CONSTRAINT on the source before Schema Conversion applies the table, then re-run "
        "Evaluation: the column is then created NOT NULL. Otherwise make sure the "
        "application never writes NULL there after cut over.",
        EffortLevel.SIMPLE,
    )


def pg_collation_rule() -> ConversionWarningRule:
    """PostgreSQL non-default column collations, which the target does not keep
    (PG_COLLATION_DROPPED)."""
    return ConversionWarningRule(
        "PG_COLLATION_DROPPED",
        "_pg_collation_warning",
        "Check the comparisons, sorting and unique keys on these columns under Aurora "
        "DSQL's default collation before cut over; where they must ignore case or accents, "
        "have the application store a normalised key column and match on that.",
        EffortLevel.MEDIUM,
    )


class TimeTypeRule(Rule):
    """Flag MySQL TIME columns: a duration type, where Aurora DSQL's time is a time of day.

    Schema Conversion graded TIME MANUAL while Evaluation said nothing, so a table of TIME
    durations read Ready at Step 1 and then failed row by row. The text is the conversion
    note's, plus what CDC does with an out-of-range value since sink plugin v54."""

    rule_id = "TIME_TYPE"

    def evaluate(self, inventory: SourceInventory) -> list[Finding]:
        from dsql_migrator.core.converter import MYSQL_TIME_NOTE

        findings: list[Finding] = []
        for table in inventory.tables:
            columns = [
                column.name for column in table.columns if _base_type(column.mysql_type) == "time"
            ]
            # A key or index over the column refuses an interval (no index support on
            # Aurora DSQL), so the remap advice has to name text for those.
            keyed = [
                name
                for name in columns
                if name in table.primary_key
                or any(name in index.columns for index in table.indexes)
            ]
            if columns:
                findings.append(
                    Finding(
                        object=ObjectKey(KIND_TABLE, table.name),
                        rule_id=self.rule_id,
                        classification=Classification.MANUAL,
                        risk=(
                            f"Columns ({', '.join(columns)}): {MYSQL_TIME_NOTE} If you "
                            "replicate with CDC, a change carrying such a value is "
                            "dead-lettered with that reason for a time column; with the "
                            "column remapped to interval, CDC writes it as an interval."
                        ),
                        recommendation=(
                            "Only time-of-day values: no action. Durations: remap the "
                            "column to interval in Schema Conversion before loading"
                            + (
                                f" -- to text for {', '.join(keyed)}, which "
                                f"{'an index or the primary key uses' if len(keyed) == 1 else 'indexes or the primary key use'}"
                                ": Aurora DSQL cannot index an interval."
                                if keyed
                                else "."
                            )
                        ),
                        effort=EffortLevel.SIMPLE,
                    )
                )
        return findings


class GeneratedColumnRule(Rule):
    """Flag MySQL generated/computed columns for review."""

    rule_id = "GENERATED_COLUMN"

    def evaluate(self, inventory: SourceInventory) -> list[Finding]:
        from dsql_migrator.core.converter import (
            mysql_generated_column_advice,
            mysql_generated_column_detail,
        )

        findings: list[Finding] = []
        for table in inventory.tables:
            # The conversion note's own text, so Step 1 and Step 2 agree (it used to claim
            # CDC never carries the value, and advised a GENERATED target column that makes
            # every CDC insert and update to the table dead-letter).
            detail = mysql_generated_column_detail(table)
            if detail is not None:
                findings.append(
                    Finding(
                        object=ObjectKey(KIND_TABLE, table.name),
                        rule_id=self.rule_id,
                        classification=Classification.MANUAL,
                        risk=detail,
                        recommendation=mysql_generated_column_advice(table),
                        effort=EffortLevel.MEDIUM,
                    )
                )
        return findings


# The trigger half of the ON UPDATE CURRENT_TIMESTAMP advice, shared with Schema
# Conversion's note on the same columns. Aurora DSQL has no ON UPDATE clause, but a BEFORE
# UPDATE trigger reproduces it -- created after the load, or it re-stamps every copied
# value CDC updates (the source's timestamp is already in the row).
ON_UPDATE_TRIGGER_ADVICE = (
    "re-create it with a BEFORE UPDATE trigger (PL/pgSQL, NEW.col := CURRENT_TIMESTAMP) "
    "created only after the data load (at cut over for a CDC migration): one that exists "
    "earlier re-stamps the copied value on every update CDC applies."
)


class AutoUpdateTimestampRule(Rule):
    """Flag columns using MySQL ON UPDATE CURRENT_TIMESTAMP."""

    rule_id = "ON_UPDATE_TIMESTAMP"

    def evaluate(self, inventory: SourceInventory) -> list[Finding]:
        findings: list[Finding] = []
        for table in inventory.tables:
            columns = [c.name for c in table.columns if c.auto_update_timestamp]
            if columns:
                names = ", ".join(columns)
                findings.append(
                    Finding(
                        object=ObjectKey(KIND_TABLE, table.name),
                        rule_id=self.rule_id,
                        classification=Classification.MANUAL,
                        risk=(
                            f"Columns ({names}) use MySQL ON UPDATE "
                            "CURRENT_TIMESTAMP (auto-updated on every row change); "
                            "Aurora DSQL does not apply this automatically."
                        ),
                        recommendation=(
                            "Set the timestamp explicitly in the application on "
                            "each update (Aurora DSQL has no ON UPDATE clause), or "
                            + ON_UPDATE_TRIGGER_ADVICE
                        ),
                        effort=EffortLevel.SIMPLE,
                    )
                )
        return findings


class UnsupportedIndexTypeRule(Rule):
    """Flag FULLTEXT/SPATIAL indexes (no Aurora DSQL equivalent).

    MANUAL/LOSS, not UNSUPPORTED: the table and its data migrate; only the search the index
    served is gone (the conversion leaves the index out). The risk is the converter's own
    note (:func:`converter._unsupported_index_type_warning`), so both steps say the same."""

    rule_id = "UNSUPPORTED_INDEX_TYPE"

    def evaluate(self, inventory: SourceInventory) -> list[Finding]:
        from dsql_migrator.core.converter import _unsupported_index_type_warning

        findings: list[Finding] = []
        for table in inventory.tables:
            warning = _unsupported_index_type_warning(table)
            if warning is None:
                continue
            findings.append(
                Finding(
                    object=ObjectKey(KIND_TABLE, table.name),
                    rule_id=self.rule_id,
                    classification=warning.classification,
                    risk=warning.message,
                    recommendation=(
                        "Implement full-text/spatial search outside the database (e.g. "
                        "Amazon OpenSearch Service), or redesign the query, before cut over."
                    ),
                    effort=EffortLevel.SIGNIFICANT,
                )
            )
        return findings


class ViewDefinitionUnreadableRule(Rule):
    """A view whose definition the source did not return, so it cannot be converted.

    Introspection reads a view's definition best-effort and keeps an EMPTY one when the read
    fails -- on MySQL the usual cause is a migration user without SHOW VIEW -- so one bad
    view does not abort the inventory. Graded AUTO, it read as "Ready" while Schema
    Conversion (which needs the definition) could only flag it for manual work."""

    rule_id = "VIEW_DEFINITION_UNREADABLE"

    def __init__(self, *, is_postgres: bool = False) -> None:
        self._is_postgres = is_postgres

    def evaluate(self, inventory: SourceInventory) -> list[Finding]:
        causes = (
            "the read of its definition failed (a view dropped or replaced while the "
            "catalog was read is reported separately, as a change during the read)"
            if self._is_postgres
            else "the migration user may lack the SHOW VIEW privilege on it, or the view "
            "may be invalid (a table it reads was dropped)"
        )
        fix = (
            "Repair the view on the source"
            if self._is_postgres
            else "Grant SHOW VIEW on its database to the migration user (a read-only "
            "privilege), or repair the view on the source"
        )
        findings: list[Finding] = []
        for view in inventory.views:
            if view.unsupported_kind or (view.definition or "").strip():
                continue
            findings.append(
                Finding(
                    object=ObjectKey(KIND_VIEW, view.name),
                    rule_id=self.rule_id,
                    classification=Classification.MANUAL,
                    risk=(
                        "The source returned no definition for this view, so it cannot be "
                        f"converted: {causes}."
                    ),
                    recommendation=(
                        f"{fix}, then re-run Step 1 (Evaluation); otherwise recreate the "
                        "view on Aurora DSQL by hand."
                    ),
                    effort=EffortLevel.MEDIUM,
                )
            )
        return findings


# The advice for the view note on a check option left out (view_check_option_note): the
# view applies as converted, read-only on Aurora DSQL, so it is the application that
# changes, not the DDL.
_VIEW_CHECK_OPTION_ADVICE = (
    "The view applies as converted. Have the application write to the view's tables "
    "instead of through the view, and check the view's WHERE rule itself where it matters."
)


class MySqlViewConversionRule(Rule):
    """Grade a MySQL view by what Schema Conversion does with it: a body it cannot convert
    (the conversion leaves a placeholder), or one calling a function it leaves untranslated
    (FIND_IN_SET, UNIX_TIMESTAMP, a user function) and that therefore fails its CREATE VIEW.
    The converter's own notes, so the two steps agree -- Evaluation used to read such a
    view AUTO beside Schema Conversion's MANUAL."""

    rule_id = "VIEW_NOT_CONVERTED"

    def evaluate(self, inventory: SourceInventory) -> list[Finding]:
        from dsql_migrator.core.converter import (
            ROLLUP_NOTE,
            SchemaConverter,
            view_check_option_note,
        )
        from dsql_migrator.core.source_time_zone import resolve_source_zone

        # A note on what the conversion already did gets its own advice: its DDL needs no change
        # for it.
        advice = {
            view_check_option_note(kind, over_view=over_view): _VIEW_CHECK_OPTION_ADVICE
            for kind in ("CASCADED", "LOCAL")
            for over_view in (False, True)
        }
        advice[ROLLUP_NOTE] = "After the load, compare its rows with the source's."

        # In the source's time zone, as Schema Conversion converts each view (G149): under
        # one that is not UTC its SYSDATE() is written, not left untranslated.
        zone = resolve_source_zone(inventory.server_settings, SourceType.MYSQL)
        converter = SchemaConverter(source_type=SourceType.MYSQL, source_zone=zone)
        findings: list[Finding] = []
        # With the tables' column types, and those of the views a view reads (G188), as
        # Schema Conversion converts each view (a binary column's bytes, a CHAR(n) column's
        # padding), and the views Aurora DSQL cannot write through (a check option over one
        # is left out): the two steps grade it alike.
        from dsql_migrator.core.converter import (
            mysql_rounds_conditions,
            mysql_view_index,
            primary_key_index,
        )

        rounds_conditions = mysql_rounds_conditions(inventory.server_settings)
        table_index, read_only_views = mysql_view_index(
            inventory.tables, inventory.views, zone, rounds_conditions
        )
        primary_keys = primary_key_index(inventory.tables, inventory.views)
        for view in inventory.views:
            if getattr(view, "unsupported_kind", None) or not (view.definition or "").strip():
                continue  # graded by VIEW_DEFINITION_UNREADABLE and the kind rules
            converted = converter.convert_view(
                view,
                tables=inventory.tables,
                table_index=table_index,
                read_only_views=read_only_views,
                rounds_conditions=rounds_conditions,
                primary_keys=primary_keys,
            )
            for warning in converted.warnings:
                findings.append(
                    Finding(
                        object=ObjectKey(KIND_VIEW, view.name),
                        rule_id=self.rule_id,
                        classification=warning.classification,
                        risk=warning.message,
                        recommendation=advice.get(
                            warning.message,
                            "Rewrite the view's target DDL in Schema Conversion before "
                            "applying, or re-create the view by hand after the load.",
                        ),
                        effort=EffortLevel.MEDIUM,
                        note_kind=warning.kind,
                    )
                )
        return findings


class ViewCompatibilityRule(Rule):
    """Flag views whose definition uses DSQL-unsupported/risky SQL constructs.

    Reuses the application anti-pattern linter on each view's definition
    (``AUTO_INCREMENT`` / ``LAST_INSERT_ID``, trigger and routine calls); a view that
    matches any of them is flagged ``MANUAL`` for review, its recommendation the linter's
    own advice for each match. The linter's row-lock and function-name matches are not
    used: MySQL stores a view without its row lock, so a lock-like match is a string or a
    name, and a function call is judged by the view's conversion (``VIEW_NOT_CONVERTED``).
    Views with a clean (or empty) definition stay ``AUTO``.
    """

    rule_id = "VIEW_UNSUPPORTED_SQL"

    def __init__(self, linter: object = None) -> None:
        """Create the rule, optionally injecting a linter (for tests)."""
        if linter is None:
            from dsql_migrator.core.linter import AppLinter

            linter = AppLinter()
        self._linter = linter

    def evaluate(self, inventory: SourceInventory) -> list[Finding]:
        from dsql_migrator.core.linter import AppSource, SourceFile

        findings: list[Finding] = []
        for view in inventory.views:
            definition = (view.definition or "").strip()
            if not definition:
                continue
            source = AppSource(
                files=[SourceFile(path=view.name, content=definition)]
            )
            matches = self._linter.scan(source)  # type: ignore[attr-defined]
            # A function call is judged by the conversion instead (VIEW_NOT_CONVERTED):
            # GROUP_CONCAT, DATE_FORMAT, STR_TO_DATE and FROM_UNIXTIME are translated, and
            # the name list missed every function that is not (FIND_IN_SET, a user one).
            # MySQL stores a view without its row lock (FOR UPDATE, LOCK IN SHARE MODE, at
            # any depth; live on 5.7, 8.0 and 8.4), so a lock match is a string or a name
            # ('wait for update', a column named `for update`), never a lock.
            matches = [
                match for match in matches
                if getattr(getattr(match, "pattern", None), "value", None)
                not in ("UNSUPPORTED_FUNCTION", "PESSIMISTIC_LOCK")
            ]
            if not matches:
                continue
            # The linter already returns the matched TEXT, its line, and a per-match
            # recommendation. Reporting ``match.pattern.value`` instead handed the
            # operator internal enum tokens (PESSIMISTIC_LOCK, UNSUPPORTED_FUNCTION) that
            # appear nowhere in their view and cannot be searched for, and the
            # recommendation sent them to an "application anti-pattern report" that NO
            # surface of this tool produces -- not a page, not an export, not a CLI
            # command (the linter's only caller is this rule). So the one artifact holding
            # the locations was the thing being pointed at, and it does not exist.
            located = ", ".join(
                f"{match.matched_text} (line {match.line})"
                for match in sorted(matches, key=lambda m: (m.line, m.column))[
                    :_MAX_VIEW_MATCHES_SHOWN
                ]
            )
            extra = len(matches) - _MAX_VIEW_MATCHES_SHOWN
            actions = list(dict.fromkeys(match.recommendation for match in matches))
            findings.append(
                Finding(
                    object=ObjectKey(KIND_VIEW, view.name),
                    rule_id=self.rule_id,
                    classification=Classification.MANUAL,
                    risk=(
                        "The view definition uses constructs Aurora DSQL does not "
                        f"support or that are risky on it: {located}"
                        + (f", and {extra} more" if extra > 0 else "")
                        + "."
                    ),
                    # Each match's own action, not one generic "rewrite the view".
                    recommendation=" ".join(actions[:_MAX_VIEW_MATCHES_SHOWN]),
                    effort=EffortLevel.MEDIUM,
                )
            )
        return findings


# ---------------------------------------------------------------------------
# Inventory-level (cluster/database-wide) checks -- not tied to one object
# ---------------------------------------------------------------------------

# An inventory rule classifies the source as a whole (e.g. spanning multiple
# databases) rather than a single object; it returns ready-made items. It also receives the
# browsed TARGET catalog when the caller has one (Evaluation browses it before assessing),
# because a database-level limit is about what the target database will hold AFTER the
# migration -- the source's objects plus what the cluster already has -- and ``None``
# otherwise (then only the source is counted).
InventoryRule = Callable[
    [SourceInventory, Optional[TargetInventory]], list[AssessmentItem]
]


def _source_databases(inventory: SourceInventory) -> list[str]:
    """Return the distinct source database prefixes from qualified object names.

    Objects are qualified as ``database.object``; the part before the first dot
    is the database. Unqualified names contribute no database. Order preserved.
    """
    databases: list[str] = []
    names = [table.name for table in inventory.tables]
    names += [view.name for view in inventory.views]
    for name in names:
        if "." in name:
            database = name.split(".", 1)[0]
            if database and database not in databases:
                databases.append(database)
    return databases


# Inventory-level checks build their AssessmentItem directly rather than going through
# _aggregate, so they must populate ``concerns`` themselves. Leaving it empty made the UI
# fall back to its pre-concerns rendering: a cluster-level finding showed bare "Risk" /
# "Recommendation" paragraphs while every table beside it used the labeled card treatment,
# so one row in the list looked like a different application. One finding is still a
# finding -- the list should not change shape because there is only one.
def _single_concern(
    item: AssessmentItem, note_kind: ConversionNoteKind = ConversionNoteKind.LOSS
) -> list[AssessmentConcern]:
    """Wrap an item's own risk/recommendation as its single concern."""
    return [
        AssessmentConcern(
            rule_id=item.rule_id,
            classification=item.classification,
            risk=item.risk,
            recommendation=item.recommendation,
            effort=item.effort,
            note_kind=note_kind,
        )
    ]


def _schemas_needed(
    inventory: SourceInventory, target_inventory: Optional[TargetInventory]
) -> tuple[list[str], list[str]]:
    """``(source schemas, other schemas already on the target)``, in first-seen order.

    Every source database (MySQL) or schema (PostgreSQL) becomes a target schema of the
    same name -- the part before the first dot of the qualified object name -- and an
    unqualified name lands in ``public``, which is never counted (see
    :data:`_BUILTIN_TARGET_SCHEMA`). Names are compared as Aurora DSQL stores them, cut to
    63 bytes: a long database name is not counted again once its schema exists, and two
    databases whose names agree in their first 63 bytes are one target schema. The browse
    lists empty schemas too (they count toward the limit).
    """
    from dsql_migrator.core.target_introspector import pg_stored_name

    source = list(
        dict.fromkeys(
            pg_stored_name(name)
            for name in _source_databases(inventory)
            if name != _BUILTIN_TARGET_SCHEMA
        )
    )
    wanted = set(source)
    existing = [
        schema.name
        for schema in (target_inventory.schemas if target_inventory is not None else [])
        if schema.name != _BUILTIN_TARGET_SCHEMA and schema.name not in wanted
    ]
    return source, existing


def _relations_after_migration(
    names: list[str],
    target_inventory: Optional[TargetInventory],
    *,
    views: bool,
) -> tuple[int, int, int]:
    """``(total, new from the source, already on the target)`` tables or views afterwards.

    A source relation that is already on the target is skipped or replaced, never added
    twice, so it adds nothing; matching is the Evaluation name-conflict rule
    (:func:`~dsql_migrator.core.target_introspector.relations_existing_on_target`).
    """
    if target_inventory is None:
        return len(names), len(names), 0
    from dsql_migrator.core.target_introspector import relations_existing_on_target

    on_target = sum(
        len(schema.views if views else schema.tables)
        for schema in target_inventory.schemas
    )
    new = len(names) - len(
        relations_existing_on_target(names, target_inventory, views=names if views else ())
    )
    return on_target + new, new, on_target


def _ceil_div(value: int, limit: int) -> int:
    return -(-value // limit)


SOURCE_VISIBILITY_RULE_ID = "SOURCE_VISIBILITY"


CATALOG_CHANGED_RULE_ID = "CATALOG_CHANGED_DURING_READ"


def catalog_changed_items(names: "Sequence[str]") -> list[AssessmentItem]:
    """The database-level item for tables and views the read listed but found gone, twice
    (dropped at that moment, or replaced by a statement that was still running): they are
    in neither this report nor the migration, which a silent skip used to hide."""
    if not names:
        return []
    shown = ", ".join(list(names)[:10]) + (f" and {len(names) - 10} more" if len(names) > 10 else "")
    item = AssessmentItem(
        object_name="source catalog",
        rule_id=CATALOG_CHANGED_RULE_ID,
        classification=Classification.MANUAL,
        risk=(
            f"{len(names)} table(s) or view(s) disappeared while the catalog was read, and "
            f"were still gone when looked for again: {shown}. They were dropped at that "
            "moment, or are being replaced (a DROP + CREATE ... AS still running, a rename "
            "swap), so they are not in this report or the migration."
        ),
        recommendation=(
            "If they should migrate, re-run Step 1 (Evaluation) once whatever replaces them "
            "has finished."
        ),
        effort=EffortLevel.SIMPLE,
        kind=KIND_DATABASE.upper(),
    )
    return [item.model_copy(update={"concerns": _single_concern(item)})]


DOTTED_SCHEMA_RULE_ID = "DOTTED_SCHEMA_NAME"


def dotted_schema_findings(
    inventory: SourceInventory, schemas: "Sequence[str]", *, is_postgres: bool = False
) -> list[Finding]:
    """An UNSUPPORTED finding on each table and view of the databases (MySQL) or schemas
    (PostgreSQL) in ``schemas``: those the catalog read found with a '.' in their name (the
    introspector's ``last_dotted_schemas``). Every step splits a qualified name at its
    first '.', so ``my.db.orders`` is taken for table ``db.orders`` of database ``my``,
    and the inventory's names alone cannot tell it from a '.' inside a table name.

    An object gets one finding, from the longest of ``schemas`` its name starts with: with
    ``my.db`` and ``my.db.x`` both dotted, ``my.db.x.t`` belongs to ``my.db.x``, and a
    second finding would name the wrong database. Pure."""
    unit = "schema" if is_postgres else "database"
    rename = (
        "Rename the schema on the source to a name without a '.' (ALTER SCHEMA ... "
        "RENAME TO ...)"
        if is_postgres
        else "Rename the database on the source to a name without a '.' (MySQL cannot "
        "rename a database: create the new one, move each table into it with RENAME "
        "TABLE, dropping its triggers first, and re-create its views and triggers there)"
    )
    recommendation = (
        f"{rename}, or leave its tables and views out of the migration: do not apply them "
        "in Schema Conversion, and do not select them in Data Migration."
    )
    longest_first = sorted(dict.fromkeys(schemas), key=len, reverse=True)
    findings: list[Finding] = []
    for kind, name in (
        *((KIND_TABLE, table.name) for table in inventory.tables),
        *((KIND_VIEW, view.name) for view in inventory.views),
    ):
        schema = next((s for s in longest_first if name.startswith(f"{s}.")), None)
        if schema is None:
            continue
        head, _, tail = schema.partition(".")
        bare = name[len(schema) + 1:]
        findings.append(
            Finding(
                object=ObjectKey(kind, name),
                rule_id=DOTTED_SCHEMA_RULE_ID,
                classification=Classification.UNSUPPORTED,
                risk=(
                    f"Its {unit}, {schema}, has a '.' in its name. The tool reads the first "
                    f"'.' of a qualified name as the one between the {unit} and the {kind}, "
                    f"so every step takes {name} for {kind} {tail}.{bare} of {unit} {head}, "
                    "and it cannot be migrated."
                ),
                recommendation=recommendation,
                effort=EffortLevel.MEDIUM,
            )
        )
    return findings


def source_visibility_items(gaps: "Sequence[str]") -> list[AssessmentItem]:
    """The database-level item for objects the source user cannot list (``gaps``, from the
    source dialect's listing probe): what is not listed is not assessed, converted or
    migrated, so a report built without it read "Ready" over objects it never saw."""
    if not gaps:
        return []
    item = AssessmentItem(
        object_name="source privileges",
        rule_id=SOURCE_VISIBILITY_RULE_ID,
        classification=Classification.MANUAL,
        risk=(
            "The source user cannot list every object, so this report may be missing some: "
            + "; ".join(gaps)
            + ". Objects that are not listed are not assessed, converted or migrated."
        ),
        recommendation=(
            "Grant the missing privileges to the migration user and re-run Step 1 "
            "(Evaluation), or list those objects as an administrator (SHOW TRIGGERS, SHOW "
            "EVENTS, SHOW PROCEDURE STATUS / SHOW FUNCTION STATUS) and review them by hand. "
            "SHOW_ROUTINE only reads; TRIGGER and EVENT also allow changing triggers and "
            "events, which is why listing them by hand may be preferable."
        ),
        effort=EffortLevel.SIMPLE,
        kind=KIND_DATABASE.upper(),
    )
    return [item.model_copy(update={"concerns": _single_concern(item, ConversionNoteKind.LOSS)})]


def source_visibility_not_checked_items() -> list[AssessmentItem]:
    """The database-level item for a report refreshed from ANOTHER source than its run
    read: that run's listing-privilege probe described its own source, and only an
    Evaluation run probes this one."""
    item = AssessmentItem(
        object_name="source privileges",
        rule_id=SOURCE_VISIBILITY_RULE_ID,
        classification=Classification.MANUAL,
        risk=(
            "Whether the source user can list every object was not checked for this "
            "source: the report was refreshed from a catalog read of another source than "
            "the Evaluation run probed. Objects the user cannot list are not assessed, "
            "converted or migrated."
        ),
        recommendation="Re-run Step 1 (Evaluation) to probe this source's privileges.",
        effort=EffortLevel.SIMPLE,
        kind=KIND_DATABASE.upper(),
    )
    return [item.model_copy(update={"concerns": _single_concern(item, ConversionNoteKind.LOSS)})]


# Findings from the PostgreSQL catalog probe (core.catalog_postgres; graded in
# core.assessor_postgres): row-level security on a table, a sequence no column owns, and the
# probe itself failing.
PG_ROW_LEVEL_SECURITY_RULE_ID = "PG_ROW_LEVEL_SECURITY"
PG_STANDALONE_SEQUENCE_RULE_ID = "PG_STANDALONE_SEQUENCE"
PG_CATALOG_UNREAD_RULE_ID = "PG_CATALOG_UNREAD"
# The note that the run's probe read the catalog at all: without it a report from before the
# probe (restored or refreshed) and a probe that found nothing looked the same.
PG_CATALOG_CHECKED_RULE_ID = "PG_CATALOG_CHECKED"

# Findings that come from probing the SOURCE at Evaluation time rather than from the
# inventory, so a re-assessment from the inventory alone (a catalog refresh, a restored
# session) cannot recompute them and has to carry them over (:func:`carry_probe_results`).
# Two shapes: an item of its own (the privilege gap, a sequence, an unread probe), and a
# concern on an inventory object's item (row-level security on a table; a '.' in the name
# of a table's or view's database or schema, which the inventory's qualified names do not
# tell from one in the table's own name).
_PROBE_ITEM_RULE_IDS = frozenset(
    {
        SOURCE_VISIBILITY_RULE_ID,
        PG_STANDALONE_SEQUENCE_RULE_ID,
        PG_CATALOG_UNREAD_RULE_ID,
        PG_CATALOG_CHECKED_RULE_ID,
    }
)
_PROBE_CONCERN_RULE_IDS = frozenset({PG_ROW_LEVEL_SECURITY_RULE_ID, DOTTED_SCHEMA_RULE_ID})


def _findings_of(item: AssessmentItem) -> list[Finding]:
    """The findings ``item`` was aggregated from, so it can be graded again with more. An
    item built without concerns (a caller-supplied assessor) keeps its own headline."""
    key = ObjectKey(item.kind.lower(), item.object_name)
    if item.concerns:
        return [
            Finding(
                object=key,
                rule_id=concern.rule_id,
                classification=concern.classification,
                risk=concern.risk,
                recommendation=concern.recommendation,
                effort=concern.effort,
                note_kind=concern.note_kind,
            )
            for concern in item.concerns
        ]
    if item.rule_id == "COMPATIBLE":
        return []
    return [
        Finding(
            object=key,
            rule_id=item.rule_id,
            classification=item.classification,
            risk=item.risk,
            recommendation=item.recommendation,
            effort=item.effort,
        )
    ]


def with_object_findings(
    report: AssessmentReport, findings: "Sequence[Finding]"
) -> AssessmentReport:
    """``report`` with ``findings`` added to the items of the objects they are about.

    Each affected item is re-aggregated exactly as :class:`CompatibilityAssessor` grades an
    object -- its own findings plus the new ones, the most severe gap governing -- so a
    finding read outside the inventory (row-level security on a table) grades the TABLE,
    instead of becoming a second, unrelated row for it. A finding replaces an existing
    concern of the same rule (re-applying is idempotent); one about an object the report
    does not hold is dropped, since there is no object to grade.

    The CDC_TOPIC_NAME advice is then read again without the tables DOTTED_SCHEMA_NAME
    marks (:func:`_topic_name_advice_without_dotted_schemas`), so a run's catalog read and a
    refresh that carries it over (:func:`carry_probe_results`) both judge a '.'/'_' twin as
    Data Migration does. Pure.
    """
    added: dict[tuple[str, str], list[Finding]] = defaultdict(list)
    for finding in findings:
        added[(finding.object.kind.upper(), finding.object.name)].append(finding)
    if not added:
        return report
    items: list[AssessmentItem] = []
    for item in report.items:
        extra = added.get((item.kind, item.object_name))
        if not extra:
            items.append(item)
            continue
        replaced = {finding.rule_id for finding in extra}
        own = [f for f in _findings_of(item) if f.rule_id not in replaced]
        items.append(_aggregate(ObjectKey(item.kind.lower(), item.object_name), own + extra))
    return AssessmentReport.from_items(_topic_name_advice_without_dotted_schemas(items))


def _topic_name_advice_without_dotted_schemas(
    items: "Sequence[AssessmentItem]",
) -> list[AssessmentItem]:
    """``items`` with the CDC_TOPIC_NAME advice read again over the tables that carry it,
    leaving out those DOTTED_SCHEMA_NAME marks.

    :class:`CdcTopicNameRule` reads the inventory alone, so a table of a database or
    schema whose name holds a '.' (``app.v2.users``) still counted: it got the advice to
    copy it in a Full load only migration, which it cannot be (it cannot be migrated at
    all), and its '.'/'_' twin (``app_v2.users``) was told CDC could stream only one of the
    two. Data Migration, given Evaluation's DOTTED_SCHEMA_NAME tables, refuses the dotted
    one on its own and streams the twin
    (:func:`~dsql_migrator.core.cdc.topic_name_refused_tables`). So such a table loses the
    advice, and every group it was in is judged without it: a pair's other member loses
    the advice, a larger group is reworded. Every member of a group carries the advice, so
    the tables that do are all the names the groups can come from; the advice is never
    added to a table that did not have it (a caller-supplied assessor without the rule
    gets none). Idempotent, and unchanged when no table carries both. Pure."""

    def tables_with(rule_id: str) -> list[str]:
        # Any of the item's findings, not only the one governing it (as _findings_of reads
        # them: an item built without concerns has only its headline).
        return [
            item.object_name
            for item in items
            if item.kind == KIND_TABLE.upper()
            and (item.rule_id == rule_id or any(c.rule_id == rule_id for c in item.concerns))
        ]

    dotted = set(tables_with(DOTTED_SCHEMA_RULE_ID))
    advised = tables_with(CDC_TOPIC_NAME_RULE_ID)
    if dotted.isdisjoint(advised):
        return list(items)
    fresh = {
        finding.object.name: finding
        for finding in cdc_topic_name_findings(n for n in advised if n not in dotted)
    }
    regrade = set(advised)
    regraded: list[AssessmentItem] = []
    for item in items:
        if item.kind != KIND_TABLE.upper() or item.object_name not in regrade:
            regraded.append(item)
            continue
        own = [f for f in _findings_of(item) if f.rule_id != CDC_TOPIC_NAME_RULE_ID]
        advice = [fresh[item.object_name]] if item.object_name in fresh else []
        regraded.append(_aggregate(ObjectKey(KIND_TABLE, item.object_name), own + advice))
    return regraded


def carry_probe_results(
    previous: AssessmentReport, recomputed: AssessmentReport
) -> AssessmentReport:
    """``recomputed`` (assessed from the inventory alone) plus what ``previous`` held from
    probing the source: the probe's own items, and its concerns re-attached to the objects
    ``recomputed`` still holds (a table no longer in the inventory loses its concern with
    it). Re-run Step 1 to probe again. Pure."""
    whole = [item for item in previous.items if item.rule_id in _PROBE_ITEM_RULE_IDS]
    attached = [
        finding
        for item in previous.items
        if item.rule_id not in _PROBE_ITEM_RULE_IDS
        for finding in _findings_of(item)
        if finding.rule_id in _PROBE_CONCERN_RULE_IDS
    ]
    report = with_object_findings(recomputed, attached)
    if whole:
        report = AssessmentReport.from_items([*report.items, *whole])
    return report


def check_multiple_source_databases(
    inventory: SourceInventory, target_inventory: Optional[TargetInventory] = None
) -> list[AssessmentItem]:
    """Note that a multi-database MySQL source lands as one schema per database.

    Advisory, not a gap. Aurora DSQL has one database per cluster, and Schema Conversion
    already creates each source database as its own schema in it (``db.table`` becomes
    ``"db"."table"``), so nothing has to be consolidated by hand. This used to be a
    MANUAL/MEDIUM finding telling the operator to "consolidate the databases into one
    cluster using separate schemas" -- the conversion's own work, and impossible past
    Aurora DSQL's 1,000-schema limit. A migration over that limit gets
    :func:`check_schema_count`'s blocker instead of this note.
    """
    databases = _source_databases(inventory)
    if len(databases) <= 1:
        return []
    source, existing = _schemas_needed(inventory, target_inventory)
    needed = len(source) + len(existing)
    if needed > _MAX_SCHEMAS_PER_DATABASE:
        return []
    # Bounded: up to 1,000 databases fit the schema limit, and every name would land in
    # the Evaluation row, the exported report and the AI DBA's prompt.
    names = _first_names(databases)
    # Unless two database names agree in their first 63 bytes: those are ONE schema (and
    # their tables' clashes are reported as NAME_COLLISION).
    apart = len(source) == len(databases)
    items = [
        AssessmentItem(
            object_name=f"{len(databases):,} source databases",
            rule_id="MULTIPLE_DATABASES",
            classification=Classification.AUTO,
            risk=(
                f"The source spans {len(databases):,} databases ({names}). "
                "Aurora DSQL has one database per cluster, so Schema Conversion creates "
                "each of them as its own schema in it (db.table becomes schema.table): "
                "nothing has to be consolidated by hand"
                + (", and names cannot collide across databases." if apart else ".")
            ),
            recommendation=(
                "Point the application at the schema-qualified names, or set its "
                "search_path to the schema, as for any database that moves into an "
                f"Aurora DSQL schema. Aurora DSQL allows {_MAX_SCHEMAS_PER_DATABASE:,} "
                f"schemas per database; this migration needs {needed:,}, counting the "
                "cluster's existing schemas."
            ),
            effort=None,
            kind=KIND_DATABASE.upper(),
        )
    ]
    return [
        item.model_copy(
            update={
                "concerns": _single_concern(item, ConversionNoteKind.RECOMMENDATION)
            }
        )
        for item in items
    ]


def check_table_count(
    inventory: SourceInventory, target_inventory: Optional[TargetInventory] = None
) -> list[AssessmentItem]:
    """Flag a migration that would put more tables in one DSQL database than it allows.

    The limit is on the DATABASE, so what counts is what the target will hold afterwards:
    the source's tables plus the tables already on the cluster, less the source tables
    that are already there. Without a target catalog only the source is counted.
    """
    names = [table.name for table in inventory.tables]
    total, new, on_target = _relations_after_migration(
        names, target_inventory, views=False
    )
    if total <= _MAX_TABLES_PER_DATABASE:
        return []
    limit = _MAX_TABLES_PER_DATABASE
    failure = (
        f"Schema Conversion's apply would fail part-way (\"creating more than {limit} "
        "tables not allowed\"), after the first tables were created"
    )
    if on_target:
        risk = (
            f"After this migration the target database would hold {total:,} tables "
            f"({new:,} new from the source plus {on_target:,} already on the cluster), but "
            f"Aurora DSQL allows at most {limit:,} tables per database (a hard limit). "
            f"{failure}."
        )
    else:
        risk = (
            f"The source has {total:,} tables, but Aurora DSQL allows at most {limit:,} "
            f"tables per database (a hard limit). {failure}."
        )
    # Advice follows the SOURCE's own size: a source that alone exceeds the limit needs
    # several clusters whatever this one holds (counting only its tables NOT yet on the
    # cluster understated that once some of them were already there).
    if len(names) > limit:
        recommendation = (
            f"Split the tables across at least {_ceil_div(len(names), limit)} Aurora DSQL "
            f"clusters (at most {limit:,} tables each) before migrating."
        )
        if on_target:
            recommendation += " Tables already on this cluster count toward its limit too."
    else:
        recommendation = (
            f"The source's {len(names):,} tables fit on their own, but the tables already "
            "on this cluster push it past the limit: migrate into a cluster with room, or "
            "remove the tables you no longer need from this one."
        )
    items = [
        AssessmentItem(
            object_name=f"{total:,} tables",
            rule_id="TABLE_COUNT_LIMIT",
            classification=Classification.UNSUPPORTED,
            risk=risk,
            recommendation=recommendation,
            effort=EffortLevel.SIGNIFICANT,
            kind=KIND_DATABASE.upper(),
        )
    ]
    return [item.model_copy(update={"concerns": _single_concern(item)}) for item in items]


def check_schema_count(
    inventory: SourceInventory,
    target_inventory: Optional[TargetInventory] = None,
    *,
    is_postgres: bool = False,
) -> list[AssessmentItem]:
    """Flag a migration that needs more schemas than one Aurora DSQL database allows.

    Each source database (MySQL) or schema (PostgreSQL) becomes a target schema, and Aurora
    DSQL allows at most 1,000 per database: a hard limit (54000 "creating more than 1000
    schemas is not allowed") that previously surfaced only part-way through Schema
    Conversion's apply, after the first schemas' tables had been created. Schemas already on
    the cluster count too, named only up to ten so the text stays short at the limit;
    ``public`` does not (see :data:`_BUILTIN_TARGET_SCHEMA`). ``is_postgres`` selects the
    engine's wording (and :func:`check_pg_schema_count` is the PostgreSQL entry).
    """
    source, existing = _schemas_needed(inventory, target_inventory)
    total = len(source) + len(existing)
    limit = _MAX_SCHEMAS_PER_DATABASE
    if total <= limit:
        return []
    unit = "schema" if is_postgres else "database"
    on_cluster = (
        f" plus {len(existing):,} already on the cluster ({_first_names(existing)})"
        if existing
        else ""
    )
    risk = (
        f"This migration needs {total:,} schemas in the target database ({len(source):,} "
        f"from the source, one per source {unit}{on_cluster}), but Aurora DSQL allows at "
        f"most {limit:,} schemas per database (a hard limit). Schema Conversion's apply "
        f"would create the first ones and then fail with \"creating more than {limit} "
        "schemas is not allowed\", leaving a partially created target."
    )
    if len(source) > limit:
        clusters = _ceil_div(len(source), limit)
        if is_postgres:
            recommendation = (
                f"Consolidate the schemas on the source to at most {limit:,}, or plan for "
                f"at least {clusters:,} Aurora DSQL clusters (at most {limit:,} schemas each). "
                "This tool reads every schema of the connected database together, so a "
                "split is done by selection: for each cluster, generate and apply only that "
                "group's objects in Schema Conversion and select the same tables in Data "
                "Migration (this verdict keeps counting the whole database)."
            )
        else:
            recommendation = (
                f"Plan for at least {clusters:,} Aurora DSQL clusters (at most {limit:,} "
                "schemas each): set Database on the Connect step to migrate one database "
                f"per run, and put at most {limit:,} databases into each cluster."
            )
        if existing:
            recommendation += " Schemas already on this cluster count toward its limit too."
    else:
        recommendation = (
            f"The source's {len(source):,} schemas fit on their own, but the schemas "
            "already on this cluster push it past the limit: migrate into a cluster with "
            "room, or remove the schemas you no longer need from this one."
        )
    items = [
        AssessmentItem(
            object_name=f"{total:,} schemas",
            rule_id="SCHEMA_COUNT_LIMIT",
            classification=Classification.UNSUPPORTED,
            risk=risk,
            recommendation=recommendation,
            effort=EffortLevel.SIGNIFICANT,
            kind=KIND_DATABASE.upper(),
        )
    ]
    return [item.model_copy(update={"concerns": _single_concern(item)}) for item in items]


def check_pg_schema_count(
    inventory: SourceInventory, target_inventory: Optional[TargetInventory] = None
) -> list[AssessmentItem]:
    """PostgreSQL-worded :func:`check_schema_count` (source schemas, not databases)."""
    return check_schema_count(inventory, target_inventory, is_postgres=True)


def check_view_count(
    inventory: SourceInventory, target_inventory: Optional[TargetInventory] = None
) -> list[AssessmentItem]:
    """Flag a migration that would put more views in one DSQL database than it allows.

    Counted like :func:`check_table_count`: the source's views plus the views already on
    the cluster, less the source views that are already there.
    """
    names = [view.name for view in inventory.views]
    total, new, on_target = _relations_after_migration(names, target_inventory, views=True)
    limit = _MAX_VIEWS_PER_DATABASE
    if total <= limit:
        return []
    where = (
        f"({new:,} new from the source plus {on_target:,} already on the cluster)"
        if on_target
        else "from the source"
    )
    if len(names) > limit:
        recommendation = (
            f"Split the views across at least {_ceil_div(len(names), limit)} Aurora DSQL "
            "clusters, or re-create only the views the application still uses."
        )
    else:
        recommendation = (
            f"The source's {len(names):,} views fit on their own, but the views already on "
            "this cluster push it past the limit: migrate into a cluster with room, or "
            "remove the views you no longer need from this one."
        )
    items = [
        AssessmentItem(
            object_name=f"{total:,} views",
            rule_id="VIEW_COUNT_LIMIT",
            classification=Classification.UNSUPPORTED,
            risk=(
                f"This migration needs {total:,} views in the target database {where}, but "
                f"Aurora DSQL allows at most {limit:,} views per database (a hard limit), "
                f"so Schema Conversion's apply would fail part-way (\"creating more than "
                f"{limit} views not allowed\")."
            ),
            recommendation=recommendation,
            effort=EffortLevel.SIGNIFICANT,
            kind=KIND_DATABASE.upper(),
        )
    ]
    return [item.model_copy(update={"concerns": _single_concern(item)}) for item in items]


# Inventory-level PostgreSQL findings (one item per extension; one for the database's
# collation), named so code that reads a finished assessment for them matches by constant
# rather than by a copy of the string.
PG_EXTENSION_UNSUPPORTED_RULE_ID = "PG_EXTENSION_UNSUPPORTED"
PG_DATABASE_COLLATION_RULE_ID = "PG_DATABASE_COLLATION"


def check_postgres_extensions(
    inventory: SourceInventory, target_inventory: Optional[TargetInventory] = None
) -> list[AssessmentItem]:
    """Report each installed PostgreSQL EXTENSION -- Aurora DSQL provides none.

    This is the pairing for filtering extension-owned objects out of the inventory. That
    filter is right (an extension's functions and tables are not the user's to re-create,
    and one ``CREATE EXTENSION pgcrypto`` otherwise added 36 UNSUPPORTED findings advising
    the operator to reimplement C functions they did not write), but on its own it would
    hide a REAL incompatibility: DSQL ships no user extensions, so any application SQL
    calling ``crypt()``, ``ST_Contains()`` or ``uuid_generate_v4()`` has to change.

    One item per extension keeps that signal in a line or two instead of hundreds of rows,
    and says the actionable thing -- which extension, and that the calls must be replaced.
    Inventory-level rather than per-object because the extension is a property of the
    database, not of any one object.
    """
    items = [
        AssessmentItem(
            object_name=name,
            rule_id=PG_EXTENSION_UNSUPPORTED_RULE_ID,
            classification=Classification.MANUAL,
            risk=(
                f"The source has the PostgreSQL extension {name} installed. Aurora DSQL "
                "provides no user extensions, so its functions, operators and types do "
                "not exist on the target. The extension's own objects are excluded from "
                "this migration (they are not yours to re-create), but any application "
                "SQL that calls it will fail after cut over."
            ),
            recommendation=(
                "Find the queries that use this extension and replace them: move the "
                "logic to the application, or to a DSQL-supported equivalent (e.g. "
                "gen_random_uuid() is built in; hashing/encryption can move to the "
                "application or AWS KMS). Data stored in an extension-provided TYPE "
                "needs a supported column type instead."
            ),
            effort=EffortLevel.MEDIUM,
            kind=KIND_DATABASE.upper(),
        )
        for name in inventory.extensions
    ]
    return [item.model_copy(update={"concerns": _single_concern(item)}) for item in items]


def check_postgres_database_collation(
    inventory: SourceInventory, target_inventory: Optional[TargetInventory] = None
) -> list[AssessmentItem]:
    """Report a source DATABASE collation that Aurora DSQL does not match.

    The per-COLUMN collation capture deliberately ignores the collation named ``default``,
    because that is not a collation -- it is "this database's default" -- and flagging every
    text column would be noise, and a false alarm when the source default already IS ``C``.
    But that left the ORDINARY case invisible: on a stock RDS/Aurora PostgreSQL the database
    collation is something like ``en_US.utf8`` and every text column inherits it, while
    Aurora DSQL runs ``C``. Measured on a live cluster: DSQL reports
    ``datcollate = 'C'``, so ``'Bob' < 'alice'`` is TRUE and ``ORDER BY`` yields
    ``A, B, a, b``; the same query on ``en_US.utf8`` gives FALSE and ``a, A, b, B``.

    So this is the DATABASE-level half of that capture, in one item rather than one per
    column -- the same pairing shape as :func:`check_postgres_extensions`. ``C`` and
    ``POSIX`` need no item: they are byte ordering, which is what the target does.

    Equality and UNIQUE are NOT affected by a deterministic collation change (only ordering
    and pattern/range behaviour), so the wording must not overstate it.
    """
    collation = (inventory.database_collation or "").strip()
    if not collation or collation.upper() in ("C", "POSIX"):
        return []
    items = [
        AssessmentItem(
            object_name=collation,
            rule_id=PG_DATABASE_COLLATION_RULE_ID,
            classification=Classification.MANUAL,
            risk=(
                f"The source database's default collation is {collation}; Aurora DSQL runs "
                "C for BOTH collation and character classification (live-verified: "
                "datcollate = datctype = 'C'). Every text column that does not name its own "
                "collation inherits this, and two things change after cut over. Ordering: "
                "ORDER BY returns a DIFFERENT order and range predicates (BETWEEN, <, >) "
                "change on mixed-case or accented data. Case folding: lower()/upper()/"
                "initcap() fold ASCII ONLY, so lower('JOSÉ') is 'josÉ' on the target but "
                "'josé' on the source, and ILIKE / ~* stop matching case-insensitively on "
                "non-ASCII text -- that changes WHICH ROWS a query returns, not just their "
                "order. Every row still migrates exactly and every row count and checksum "
                "matches, so nothing else flags it. Equality and UNIQUE enforcement on the "
                "stored values are unchanged."
            ),
            recommendation=(
                "Review the queries whose RESULT ORDER matters (paged listings, "
                "'first/last by name', range filters on text), and separately any predicate "
                "using ILIKE, ~*, lower() or upper() on data that is not pure ASCII. Note "
                "what is NOT available on the target: Aurora DSQL accepts only the C / "
                "POSIX / default collations -- 'unicode' and 'ucs_basic' are listed in "
                "pg_collation but rejected in use ('provided collation is not supported') "
                "-- so a COLLATE clause cannot restore linguistic ordering, and there is no "
                "unaccent() either. Where the source behaviour must be preserved, have the "
                "APPLICATION store a normalised sort/match key alongside the text (lower- "
                "and accent-folded at write time) and order or filter on that column."
            ),
            effort=EffortLevel.MEDIUM,
            kind=KIND_DATABASE.upper(),
        )
    ]
    return [item.model_copy(update={"concerns": _single_concern(item)}) for item in items]


MIXED_CASE_RULE_ID = "MIXED_CASE_IDENTIFIERS"


def check_mixed_case_identifiers(
    inventory: SourceInventory, target_inventory: Optional[TargetInventory] = None
) -> list[AssessmentItem]:
    """Note the MySQL names with upper-case letters, which unquoted SQL cannot reach on DSQL.

    Schema Conversion keeps every name exactly as the source spells it by quoting it, and
    Aurora DSQL, like PostgreSQL, folds an UNQUOTED name to lower case. MySQL matches column
    names case-insensitively (and table names too where lower_case_table_names is set), so
    application SQL that writes ``CustomerId`` or ``Orders`` unquoted worked there and finds
    nothing after cut over -- with no finding anywhere until then. Tables whose names differ
    only by case (possible where MySQL's table names are case-sensitive) cannot both be
    reached unquoted at all."""
    # Aurora DSQL (a UTF8 database) folds only ASCII A-Z in an unquoted name, so a name
    # whose only capitals are non-ASCII (Ürün, Сумма) is reached unquoted as spelled.
    def upper(name: str) -> bool:
        return any("A" <= ch <= "Z" for ch in name)

    schemas: set[str] = set()
    relations: list[str] = []
    columns: list[str] = []
    by_folded: dict[tuple[str, str], list[str]] = {}
    for relation in (*inventory.tables, *inventory.views):
        schema, _, bare = relation.name.partition(".")
        if not bare:
            schema, bare = "", schema
        if schema and upper(schema):
            schemas.add(schema)
        if upper(bare):
            relations.append(relation.name)
        by_folded.setdefault(
            (pg_fold_unquoted(schema), pg_fold_unquoted(bare)), []
        ).append(relation.name)
    for table in inventory.tables:
        columns.extend(f"{table.name}.{c.name}" for c in table.columns if upper(c.name))
    if not (schemas or relations or columns):
        return []
    counts = ", ".join(
        part
        for part in (
            f"{len(schemas)} database name(s)" if schemas else "",
            f"{len(relations)} table/view name(s)" if relations else "",
            f"{len(columns)} column name(s)" if columns else "",
        )
        if part
    )
    examples = ", ".join([*sorted(schemas), *relations, *columns][:5])
    pairs = [names for names in by_folded.values() if len(names) > 1]
    risk = (
        f"{counts} contain upper-case letters (for example {examples}). Schema Conversion "
        "keeps every name exactly as spelled by quoting it, and Aurora DSQL folds an "
        "UNQUOTED name to lower case -- so application SQL that writes these names "
        "unquoted, which MySQL accepted (it matches column names case-insensitively), "
        "finds nothing after cut over."
    )
    if pairs:
        risk += (
            " These names differ only by case, so they cannot both be reached unquoted: "
            + "; ".join(" / ".join(names) for names in pairs[:5])
            + "."
        )
    item = AssessmentItem(
        object_name="identifier case",
        rule_id=MIXED_CASE_RULE_ID,
        classification=Classification.MANUAL,
        risk=risk,
        recommendation=(
            "Before cut over, quote these names in the application's SQL exactly as they "
            "are spelled (\"CustomerId\"). Or rename them to lower case on the SOURCE "
            "before Schema Conversion (MySQL still finds a column whatever case unquoted SQL "
            "writes; a table rename needs lower_case_table_names or the application's own "
            "change). Never rename them on the target before cut over: Full Load, CDC, "
            "Validation and the cut-over DDL all address the source spelling."
        ),
        effort=EffortLevel.MEDIUM,
        kind=KIND_DATABASE.upper(),
    )
    return [item.model_copy(update={"concerns": _single_concern(item)})]


# ---------------------------------------------------------------------------
# Source server settings (G148): what MySQL does for the application under them
# ---------------------------------------------------------------------------

SQL_MODE_RULE_ID = "SQL_MODE"
ZERO_DATES_RULE_ID = "ZERO_DATES"
IMPLICIT_TIMESTAMP_RULE_ID = "EXPLICIT_DEFAULTS_FOR_TIMESTAMP"
AUTO_INCREMENT_STEP_RULE_ID = "AUTO_INCREMENT_STEP"

# MySQL's composite modes as the flags they stand for. A GLOBAL value lists the flags as well,
# but one that names only the composite reads the same.
_SQL_MODE_COMPOSITES: dict[str, tuple[str, ...]] = {
    "ANSI": (
        "REAL_AS_FLOAT", "PIPES_AS_CONCAT", "ANSI_QUOTES", "IGNORE_SPACE", "ONLY_FULL_GROUP_BY",
    ),
    "TRADITIONAL": (
        "STRICT_TRANS_TABLES", "STRICT_ALL_TABLES", "NO_ZERO_IN_DATE", "NO_ZERO_DATE",
        "ERROR_FOR_DIVISION_BY_ZERO", "NO_ENGINE_SUBSTITUTION",
    ),
}
# Where the setting is changed on RDS / Aurora. Aurora MySQL's auto_increment_increment and
# auto_increment_offset are cluster-level parameters (DB cluster parameter group only), while
# sql_mode and explicit_defaults_for_timestamp are instance-level: the DB cluster parameter
# group holds their default, and an instance's DB parameter group that sets one wins there.
_SETTINGS_PARAMETER_GROUP = (
    "the source's DB parameter group (Aurora MySQL: its DB cluster parameter group)"
)
_INSTANCE_SETTINGS_PARAMETER_GROUP = (
    "the source's DB parameter group (Aurora MySQL: its DB cluster parameter group, or the "
    "DB parameter group of an instance that overrides it)"
)


def _sql_mode_flags(value: str) -> set[str]:
    """The flags of a MySQL ``sql_mode`` value, upper case, composites expanded."""
    flags = {part.strip().upper() for part in value.split(",") if part.strip()}
    for composite, parts in _SQL_MODE_COMPOSITES.items():
        if composite in flags:
            flags.update(parts)
    return flags


def _readable_sql_mode(value: Optional[str]) -> bool:
    """A ``sql_mode`` whose flags can be read: names separated by commas -- not an old
    server's number, nor an expression init_connect sets it to (CONCAT(@@sql_mode, ...))."""
    return isinstance(value, str) and re.fullmatch(
        r"\s*(?:[A-Za-z_]\w*(?:\s*,\s*[A-Za-z_]\w*)*)?\s*", value
    ) is not None


def _init_connect_sql_mode(settings: "dict[str, str]") -> Optional[str]:
    """The sql_mode the source's init_connect sets for every session of a user without
    CONNECTION_ADMIN or SUPER -- the application's -- after the GLOBAL value (G161), as the
    MySQL dialect recorded it; None when it sets none."""
    from dsql_migrator.core.source_time_zone import init_connect_key

    value = settings.get(init_connect_key("sql_mode"))
    return value if isinstance(value, str) else None


def _unread_init_connect_mode(assigned: Optional[str]) -> str:
    """The sentence for an init_connect sql_mode that is an expression, else ``''``."""
    if assigned is None or _readable_sql_mode(assigned):
        return ""
    return (
        f" Its init_connect sets the application's sessions' sql_mode to {assigned}, which the "
        "tool cannot read: check SELECT @@SESSION.sql_mode as the application's user."
    )


def _first_names(names: "Sequence[str]", limit: int = 10) -> str:
    """``a, b, c and N more``: the first ``limit`` names, then how many are left."""
    shown = ", ".join(names[:limit])
    return shown + (f" and {len(names) - limit:,} more" if len(names) > limit else "")


def _database_item(
    *,
    object_name: str,
    rule_id: str,
    risk: str,
    recommendation: str,
    effort: Optional[EffortLevel],
    advisory: bool = False,
) -> AssessmentItem:
    """One database-level item with its single concern: a MANUAL gap, or -- ``advisory`` --
    an AUTO note with no effort, shown as a recommendation."""
    item = AssessmentItem(
        object_name=object_name,
        rule_id=rule_id,
        classification=Classification.AUTO if advisory else Classification.MANUAL,
        risk=risk,
        recommendation=recommendation,
        effort=None if advisory else effort,
        kind=KIND_DATABASE.upper(),
    )
    note_kind = ConversionNoteKind.RECOMMENDATION if advisory else ConversionNoteKind.LOSS
    return item.model_copy(update={"concerns": _single_concern(item, note_kind)})


def check_mysql_sql_mode(
    inventory: SourceInventory, target_inventory: Optional[TargetInventory] = None
) -> list[AssessmentItem]:
    """The flags of the source's GLOBAL ``sql_mode`` that matter after the move, in one item.

    Every application session starts from that mode (the tool's own sessions read with their
    own, ALLOW_INVALID_DATES alone), so it says what the application and the source's data
    were allowed to do:
    without ONLY_FULL_GROUP_BY a view or query may select a column it neither groups nor
    aggregates, which Aurora DSQL rejects (42803); under ANSI_QUOTES or PIPES_AS_CONCAT the
    application's SQL means something else in MySQL's default mode, which the Query
    Converter reads. None of these is a fault of the conversion, so the item names what to
    check, not a fix it made. What the zero-date and strict flags let the source store is
    its own item, ZERO_DATES (:func:`check_mysql_zero_dates`). Where the source's
    init_connect sets the mode (G161), the application's sessions run with that one, which
    is graded instead. Nothing when the mode was not read, is numeric (an old server's
    form), or none of the flags matter."""
    value = inventory.server_settings.get("sql_mode")
    assigned = _init_connect_sql_mode(inventory.server_settings)
    if assigned is not None and _readable_sql_mode(assigned):
        graded = assigned
        subject = (
            f"The source's init_connect sets sql_mode '{assigned}' for every session of a "
            "user without CONNECTION_ADMIN or SUPER -- the application's"
            + (f" (the global sql_mode is '{value}')" if value is not None else "")
            + ". "
        )
    else:
        graded = value
        subject = f"The source's global sql_mode is '{value}'.{_unread_init_connect_mode(assigned)} "
    if graded is None or graded.strip().isdigit():
        return []
    flags = _sql_mode_flags(graded)
    risks: list[str] = []
    advice: list[str] = []
    if "ONLY_FULL_GROUP_BY" not in flags:
        risks.append(
            "Without ONLY_FULL_GROUP_BY, a view or an application query may select a column "
            "that is neither grouped, aggregated, nor fixed by a grouped primary key, and "
            "MySQL returns a value from one of the group's rows. Aurora DSQL rejects such a "
            "query (SQLSTATE 42803: the column must appear in the GROUP BY clause or be used "
            "in an aggregate function) -- a view when Schema Conversion applies it, an "
            "application query when it runs after cut over."
        )
        advice.append(
            "Group or aggregate every selected column of a view Evaluation flags (ANY_VALUE() "
            "keeps one value where MySQL picked one), and convert the application's GROUP BY "
            "queries with the Query Converter before cut over: it flags the ones Aurora DSQL "
            "refuses."
        )
    special = [flag for flag in ("ANSI_QUOTES", "PIPES_AS_CONCAT") if flag in flags]
    if special:
        meanings = []
        if "ANSI_QUOTES" in flags:
            meanings.append('"name" is an identifier, not a string')
        if "PIPES_AS_CONCAT" in flags:
            meanings.append("a || b concatenates instead of meaning OR")
        risks.append(
            f"With {' and '.join(special)}, application SQL written for that mode "
            f"({'; '.join(meanings)}) means something else in MySQL's default mode, which is "
            "how the Query Converter reads SQL: it converts such a statement into a different "
            "one. The tool's own reads are not affected: its source sessions run with sql_mode "
            "'ALLOW_INVALID_DATES', which has neither."
        )
        advice.append(
            "Rewrite application SQL for MySQL's default mode before pasting it into the Query "
            "Converter (backticks around names, CONCAT() for ||)."
        )
    unread = assigned is not None and not _readable_sql_mode(assigned)
    if unread and not risks:
        # G182: the application's mode is not the global one graded above, and nothing tells
        # what it is -- the very ways to relax a mode are expressions (REPLACE(@@sql_mode,
        # 'ONLY_FULL_GROUP_BY', '')) -- so the flags it may lack or add are named to check.
        risks.append(
            "If that mode lacks ONLY_FULL_GROUP_BY, a view or an application query may select "
            "a column that is neither grouped, aggregated, nor fixed by a grouped primary key, "
            "which Aurora DSQL rejects (SQLSTATE 42803) -- a view when Schema Conversion "
            "applies it, an application query when it runs after cut over; with ANSI_QUOTES or "
            "PIPES_AS_CONCAT, application SQL written for that mode means something else in "
            "MySQL's default mode, which is how the Query Converter reads SQL."
        )
        advice.append(
            "Run SELECT @@SESSION.sql_mode as the application's user. Without "
            "ONLY_FULL_GROUP_BY there, group or aggregate every selected column of a view "
            "Evaluation flags and convert the application's GROUP BY queries with the Query "
            "Converter before cut over (it flags the ones Aurora DSQL refuses); with ANSI_QUOTES or "
            "PIPES_AS_CONCAT, rewrite application SQL for MySQL's default mode before pasting "
            "it into the Query Converter."
        )
    if not risks:
        return []
    advice.append(
        "To change what the source accepts from now on, set sql_mode in "
        + ("the init_connect of " if assigned is not None else "")
        + _INSTANCE_SETTINGS_PARAMETER_GROUP
        + (", which sets it after the global value" if assigned is not None else "")
        + "; it reaches new connections without a reboot. "
        "Test the application first: a stricter mode rejects writes it makes today."
    )
    return [
        _database_item(
            object_name="sql_mode",
            rule_id=SQL_MODE_RULE_ID,
            risk=subject + " ".join(risks),
            recommendation=" ".join(advice),
            effort=EffortLevel.MEDIUM,
        )
    ]


# How many tables' check queries the ZERO_DATES item spells out; the rest are counted.
_ZERO_DATE_QUERIES_SHOWN = 5


def check_mysql_zero_dates(
    inventory: SourceInventory, target_inventory: Optional[TargetInventory] = None
) -> list[AssessmentItem]:
    """Zero and invalid dates (G150): the source's GLOBAL ``sql_mode`` lets it store dates
    Aurora DSQL has no value for (no NO_ZERO_DATE or no NO_ZERO_IN_DATE, no strict mode, or
    ALLOW_INVALID_DATES), or a column's DEFAULT writes a zero date, so the selected tables'
    DATE / DATETIME / TIMESTAMP columns may hold one. Evaluation reads no rows: the item
    lists those columns, says what Full Load and CDC write for such a value
    (:mod:`dsql_migrator.core.mysql_zero_dates` -- and that a day the month does not have
    stops CDC), and gives the query per table that counts the rows holding one. Nothing when
    no table has such a column, or neither the mode (unread counts as nothing let in, like
    the other setting checks) nor a DEFAULT lets one in."""
    from dsql_migrator.core.converter import _is_zero_temporal_literal
    from dsql_migrator.core.mysql_zero_dates import check_query, temporal_base

    columns = [
        f"{table.name}.{column.name}"
        for table in inventory.tables
        for column in table.columns
        if temporal_base(column) is not None
    ]
    if not columns:
        return []
    zero_defaults = [
        f"{table.name}.{column.name}"
        for table in inventory.tables
        for column in table.columns
        if temporal_base(column) is not None
        and column.default is not None
        and not column.default_is_expression
        and _is_zero_temporal_literal(column.default)
    ]
    value = inventory.server_settings.get("sql_mode")
    assigned = _init_connect_sql_mode(inventory.server_settings)
    # The modes the source's sessions run with: the global one, and the one its init_connect
    # sets for the application's (G161). What either lets in may be there, so each flag test
    # below holds when it holds for either (the NO_ flags kept only where both have them).
    modes = [mode for mode in (value, assigned) if mode is not None and _readable_sql_mode(mode)]
    read = bool(modes)
    each = [_sql_mode_flags(mode) for mode in modes]
    flags = set.intersection(*each) | (set.union(*each) & {"ALLOW_INVALID_DATES"}) if each else set()
    strict = read and all(mode & {"STRICT_TRANS_TABLES", "STRICT_ALL_TABLES"} for mode in each)
    reasons = [
        reason
        for reason, applies in (
            ("no NO_ZERO_DATE", "NO_ZERO_DATE" not in flags),
            ("no NO_ZERO_IN_DATE", "NO_ZERO_IN_DATE" not in flags),
            ("no strict mode (STRICT_TRANS_TABLES or STRICT_ALL_TABLES)", not strict),
            ("ALLOW_INVALID_DATES", "ALLOW_INVALID_DATES" in flags),
        )
        if applies and read
    ]
    # An init_connect mode the tool cannot read (G182) may let in any of them: it is how a
    # mode is relaxed (CONCAT(@@sql_mode, ',ALLOW_INVALID_DATES')).
    unread = assigned is not None and not _readable_sql_mode(assigned)
    if not reasons and not zero_defaults and not unread:
        return []
    # Only what these flags let in: a zero date unless strict mode and NO_ZERO_DATE refuse it
    # (without strict mode NO_ZERO_DATE only warns) -- or a DEFAULT writes one --, a zero month
    # or day unless NO_ZERO_IN_DATE is set (without strict mode it becomes a zero date), and a
    # day the month does not have only under ALLOW_INVALID_DATES.
    zero_date = unread or bool(zero_defaults) or (read and ("NO_ZERO_DATE" not in flags or not strict))
    zero_part_read = read and "NO_ZERO_IN_DATE" not in flags
    invalid_day_read = "ALLOW_INVALID_DATES" in flags
    zero_part = unread or zero_part_read
    invalid_day = unread or invalid_day_read
    risks: list[str] = []
    if unread and not reasons:
        risks.append(
            f"The source's init_connect sets the application's sessions' sql_mode to {assigned}, "
            "which the tool cannot read"
            + (f" (the global sql_mode is '{value}', which lets none in)" if read else "")
            + ": check SELECT @@SESSION.sql_mode as the application's user. Without "
            "NO_ZERO_DATE, NO_ZERO_IN_DATE or strict mode (STRICT_TRANS_TABLES or "
            "STRICT_ALL_TABLES), or with ALLOW_INVALID_DATES, the application can store dates "
            "Aurora DSQL has no value for: a zero date ('0000-00-00'), a zero month or day "
            "('2024-00-15') or a day the month does not have ('2024-02-31')."
        )
    if reasons:
        examples = [
            example
            for example, applies in (
                ("a zero date ('0000-00-00')", "NO_ZERO_DATE" not in flags or not strict),
                ("a zero month or day ('2024-00-15')", zero_part_read),
                ("a day the month does not have ('2024-02-31')", invalid_day_read),
            )
            if applies
        ]
        listed = (
            ", ".join(examples[:-1]) + " or " + examples[-1] if len(examples) > 1 else examples[0]
        )
        lenient = (
            " Without strict mode MySQL also stores an invalid date it is given as a zero "
            "date, with only a warning."
            if not strict
            else ""
        )
        if assigned is None or not _readable_sql_mode(assigned):
            subject = f"The source's global sql_mode is '{value}', which lets"
        elif len(modes) > 1:
            subject = (
                f"The source's global sql_mode is '{value}' and its init_connect sets "
                f"'{assigned}' for the application's sessions, which between them let"
            )
        else:
            subject = f"The source's init_connect sets sql_mode '{assigned}' for the application's sessions, which lets"
        risks.append(
            f"{subject} it store dates Aurora DSQL has no value for ({'; '.join(reasons)}): "
            f"{listed}.{lenient}{_unread_init_connect_mode(assigned)}"
        )
    if zero_defaults:
        risks.append(
            "A column whose DEFAULT is the zero date holds one in every row written without "
            f"a value for it ({_counted(zero_defaults, 'column')}); Schema Conversion drops "
            "that DEFAULT (DEFAULT_DROPPED)."
        )
    risks.append(
        "The DATE, DATETIME and TIMESTAMP columns of the selected tables may hold such "
        f"values ({_counted(columns, 'column')})."
    )
    zero_kinds = [
        kind
        for kind, applies in (("a zero date", zero_date), ("a zero month or day", zero_part))
        if applies
    ]
    mapped = []
    if zero_kinds:
        subject = (
            "a zero date, or a zero month or day," if len(zero_kinds) > 1 else zero_kinds[0]
        )
        mapped.append(
            f"{subject} becomes NULL where the column allows NULL, and otherwise the "
            "column's DEFAULT when that is a date, or else 1970-01-01 (1970-01-01 00:00:00 in "
            "a DATETIME); the zero TIMESTAMP becomes 1970-01-01 00:00:00 UTC"
        )
    if invalid_day:
        mapped.append(
            "a day the month does not have becomes 1970-01-01 (1970-01-01 00:00:00 in a "
            "DATETIME), Debezium's substitute for a date it cannot read"
        )
    risks.append(
        "Full Load writes each such value as the CDC connector (Debezium) writes it from the "
        f"binary log, and Validation compares the source the same way: {'; '.join(mapped)}."
        + (
            " CDC cannot carry a day the month does not have: the source connector stops at "
            "the first change to a row that holds one, in any table the binary log records, "
            "and stops there again each time it is restarted."
            if invalid_day
            else ""
        )
    )
    # A key column's value is not mapped (G154): mapped keys fall onto one.
    key_columns = [
        f"{table.name}.{column.name}"
        for table in inventory.tables
        for column in table.columns
        if column.name in table.primary_key and temporal_base(column) is not None
    ]
    if key_columns:
        risks.append(
            f"A primary key column is the exception ({_counted(key_columns, 'column')}): "
            "mapped, rows whose keys hold such dates would fall onto one key, so Full Load "
            "leaves the value as stored, which Aurora DSQL rejects (SQLSTATE 22008) -- the row "
            "is quarantined and Validation reports the difference -- while CDC writes a change "
            "to such a row at the mapped key, where it can overwrite or delete the row whose "
            "key that is."
        )
    unique_columns = [
        f"{table.name}.{column.name}"
        for table in inventory.tables
        for column in table.columns
        if column.name not in table.primary_key
        and temporal_base(column) is not None
        and any(index.unique and column.name in index.columns for index in table.indexes)
    ]
    if unique_columns:
        # Not mapped either (G187): mapped, the duplicate failed the table's load.
        risks.append(
            f"In a unique key ({_counted(unique_columns, 'column')}), Full Load leaves such a "
            "date as stored too: mapped, different such dates could become one value, or the "
            "value another row holds, and the load would fail on the duplicate. Aurora DSQL "
            "rejects the stored value (SQLSTATE 22008), so the row is quarantined and "
            "Validation reports the difference, while CDC writes a change to such a row with "
            "the mapped value and dead-letters it when another row holds that value (SQLSTATE "
            "23505)."
        )
    queries = [
        query
        for table in inventory.tables
        if (query := check_query(table)) is not None
    ]
    shown = " ".join(queries[:_ZERO_DATE_QUERIES_SHOWN])
    more = len(queries) - _ZERO_DATE_QUERIES_SHOWN
    advice = [
        "Evaluation reads no rows. To count the rows that hold such a date, run on the source, "
        f"for each table (each reads its table once): {shown}"
        + (
            f" -- and {more:,} more table{'' if more == 1 else 's'}, the same test over "
            "their DATE, DATETIME and TIMESTAMP columns."
            if more > 0
            else ""
        ),
        "Where the value Full Load writes is not what the row should hold"
        + (", and in every primary or unique key that holds such a date"
           if key_columns or unique_columns else "")
        + ", correct the row on the source before the Full Load."
        + (
            # G156: a correction is itself a change CDC replays from its start point.
            " Correct every day the month does not have before CDC's start point is "
            "recorded -- the Full Load in Full load + CDC, Start CDC in CDC only: CDC stops at "
            "the first binary-log change to a row that holds one, and a correction made "
            "after that point is such a change. Corrected after it, take a newer start point "
            "(Re-run Full Load choosing Drop & reload) before Start CDC; a CDC that already "
            "stopped at one starts again only from a newer start point."
            if invalid_day
            else ""
        ),
        "Before cut over, change the application SQL that writes or compares with such a "
        "date: Aurora DSQL rejects one in an INSERT, an UPDATE or a WHERE (SQLSTATE 22008), "
        "and the rows a comparison with it found (deleted_at = '0000-00-00 00:00:00', or "
        "deleted_at = 0: MySQL reads the number 0 compared with a date as the zero date, and "
        "Aurora DSQL compares no date with a number, SQLSTATE 42883) now hold NULL, the "
        "column's DEFAULT or 1970-01-01, as above -- compare with IS NULL or that value "
        "instead.",
    ]
    if reasons or unread:
        advice.append(
            f"To make the source refuse them from now on, set sql_mode in "
            f"{_INSTANCE_SETTINGS_PARAMETER_GROUP}"
            + (" (and in its init_connect, which sets it after the global value)" if assigned is not None else "")
            + " with strict mode, NO_ZERO_DATE and "
            "NO_ZERO_IN_DATE, and without ALLOW_INVALID_DATES; it reaches new connections "
            "without a reboot. Test the application first: a stricter mode rejects writes it "
            "makes today."
        )
    return [
        _database_item(
            object_name="zero and invalid dates",
            rule_id=ZERO_DATES_RULE_ID,
            risk=" ".join(risks),
            recommendation=" ".join(advice),
            effort=EffortLevel.MEDIUM,
        )
    ]


def check_mysql_explicit_defaults_for_timestamp(
    inventory: SourceInventory, target_inventory: Optional[TargetInventory] = None
) -> list[AssessmentItem]:
    """``explicit_defaults_for_timestamp=OFF``: MySQL's implicit TIMESTAMP behaviours.

    Under it, writing NULL to a TIMESTAMP column not declared NULL stores the current time
    (decided by the session's value when the row is written, so every such column of the
    selected tables is affected), and a table created under it gets implicit DEFAULT / ON
    UPDATE attributes -- which are in the definitions Schema Conversion reads, with findings
    of their own. The NULL write is what nothing carries: the target column keeps its NOT
    NULL. Nothing when the setting is ON or unread, or no table has such a column."""
    value = (inventory.server_settings.get("explicit_defaults_for_timestamp") or "").strip()
    if value.upper() not in ("OFF", "0"):
        return []
    columns = [
        f"{table.name}.{column.name}"
        for table in inventory.tables
        for column in table.columns
        if _base_type(column.mysql_type) == "timestamp" and not column.nullable
    ]
    if not columns:
        return []
    return [
        _database_item(
            object_name="explicit_defaults_for_timestamp",
            rule_id=IMPLICIT_TIMESTAMP_RULE_ID,
            risk=(
                "The source runs explicit_defaults_for_timestamp=OFF. Under it, MySQL "
                "stores the current date and time when NULL is written to a TIMESTAMP column "
                "that is not declared NULL, and gives a table created under it implicit "
                "TIMESTAMP attributes (the first such column DEFAULT CURRENT_TIMESTAMP ON "
                "UPDATE CURRENT_TIMESTAMP, the others a zero default). The attributes are in "
                "the column definitions Schema Conversion reads, and their ON UPDATE and "
                "zero-default parts have findings of their own (ON_UPDATE_TIMESTAMP, "
                "DEFAULT_DROPPED). The NULL write is not reproduced: on Aurora DSQL the "
                "converted column keeps NOT NULL, so an INSERT or UPDATE that writes NULL to "
                "it fails (SQLSTATE 23502). TIMESTAMP columns declared NOT NULL "
                f"({len(columns):,}): {_first_names(columns)}."
            ),
            recommendation=(
                "Before cut over, make the application write the time itself wherever it "
                "writes NULL to these columns -- or leave the column out of the INSERT, so "
                "its default applies. To find such writes while the source still serves the "
                "application, run it against explicit_defaults_for_timestamp=ON, under which "
                "MySQL no longer turns them into the current time: set it in "
                f"{_INSTANCE_SETTINGS_PARAMETER_GROUP}, and reboot where the parameter is static."
            ),
            effort=EffortLevel.SIMPLE,
        )
    ]


def check_mysql_auto_increment_step(
    inventory: SourceInventory, target_inventory: Optional[TargetInventory] = None
) -> list[AssessmentItem]:
    """``auto_increment_increment`` above 1: MySQL issues AUTO_INCREMENT values that far
    apart (``auto_increment_offset`` + N x ``auto_increment_increment``), usually so that
    several writers never issue the same key, while the target's identity steps by 1 from
    where the migration moves it. An increment of 1 issues consecutive values whatever the
    offset (MySQL ignores an offset larger than the increment), so there is nothing to tell.
    Nothing either when no table has an AUTO_INCREMENT key, or the setting was not read."""
    def _number(name: str) -> Optional[int]:
        try:
            return int(str(inventory.server_settings.get(name, "")).strip())
        except ValueError:
            return None

    increment = _number("auto_increment_increment")
    if increment is None or increment <= 1:
        return []
    tables = [table.name for table in inventory.tables if table.auto_increment_column]
    if not tables:
        return []
    offset = _number("auto_increment_offset")
    offset_text = f", auto_increment_offset {offset}" if offset is not None else ""
    return [
        _database_item(
            object_name="auto_increment_increment",
            rule_id=AUTO_INCREMENT_STEP_RULE_ID,
            risk=(
                f"The source's auto_increment_increment is {increment}{offset_text}: MySQL "
                f"issues each table's AUTO_INCREMENT values {increment} apart "
                "(auto_increment_offset + N x auto_increment_increment), usually so that "
                "several servers that each take writes never issue the same key. On Aurora "
                "DSQL a key the conversion keeps generating is an identity that steps by 1 "
                "from where the migration moves it (past the loaded rows and the source's own "
                "counter), so new keys no longer follow that pattern: they take the values in "
                "between and interleave differently with keys issued anywhere else. Tables "
                f"with an AUTO_INCREMENT key ({len(tables):,}): {_first_names(tables)}."
            ),
            recommendation=(
                "The migration needs no change on the source. Before cut over, check whether "
                "anything relies on the step or the offset -- another writer issuing the keys "
                "in between, a key read to tell which server wrote the row, ranges reserved "
                "per server -- and move that logic to the application. The values come from "
                f"{_SETTINGS_PARAMETER_GROUP}."
            ),
            effort=EffortLevel.SIMPLE,
        )
    ]


# ---------------------------------------------------------------------------
# The source's time zone (G149): what Schema Conversion writes in it, and what it cannot
# ---------------------------------------------------------------------------

SOURCE_TIME_ZONE_RULE_ID = "SOURCE_TIME_ZONE"


def _zone_clock_text(zone: "SourceZone") -> str:
    """:meth:`SourceZone.clock_sql` as a sentence quotes it, without its outer parentheses."""
    return zone.clock_sql()[1:-1]


def _zone_link_note(zone: "SourceZone") -> str:
    """For a zone the source names by a tzdata link (G192), that the conversion writes the
    zone's own name, and why; empty otherwise."""
    if not zone.link:
        return ""
    return (
        f"; '{zone.link}' is a tzdata link to that zone, so Schema Conversion writes the "
        "zone's own name, which every PostgreSQL build reads as that zone -- a build may "
        "lack the link, and a default or view that names a zone the build does not know is "
        "accepted and fails only when a row takes the default or the view is read"
    )


def _counted(names: "Sequence[str]", noun: str) -> str:
    """``3 columns: a, b, c`` (the first ten, then how many more)."""
    return f"{len(names):,} {noun}{'' if len(names) == 1 else 's'}: {_first_names(names)}"


def _pg_single_role_zones(
    settings: "dict[str, str]", *, login: bool
) -> "list[tuple[str, str]]":
    """``(statement, value)`` of each TimeZone default ALTER ROLE gives a single role (G148
    records them): the migration user's own (G164 marks them) when ``login``, else the
    others'."""
    from dsql_migrator.core.source_dialect.postgres import PG_LOGIN_ZONE_MARK

    found = []
    for key, value in settings.items():
        if not key.startswith("TimeZone (ALTER ROLE ") or key.startswith(
            "TimeZone (ALTER ROLE ALL"
        ):
            continue
        own = key.endswith(PG_LOGIN_ZONE_MARK)
        if own is login:
            found.append(
                (key[len("TimeZone ("):-len(PG_LOGIN_ZONE_MARK) if own else -1], value)
            )
    return found


def _pg_role_zones(settings: "dict[str, str]", *, login: bool = True) -> str:
    """The TimeZone defaults ALTER ROLE gives single roles, as a sentence -- an application
    that connects as such a role gets its zone, not the database's. The migration user's own
    (left out unless ``login``) is said to be its own: it is not another role's, and an
    application that connects as the migration user gets it."""
    entries = [
        f"{scope} '{value}'" for scope, value in _pg_single_role_zones(settings, login=False)
    ]
    entries += [
        f"the migration user's {scope} '{value}'"
        for scope, value in (_pg_single_role_zones(settings, login=True) if login else ())
    ]
    if not entries:
        return ""
    return (
        f" Some roles have a TimeZone default of their own ({', '.join(entries)}): an "
        "application that connects as one of them gets that zone instead."
    )


def pg_role_zones_note(settings: "dict[str, str]") -> str:
    """The sentence a PostgreSQL source's ``SOURCE_TIME_ZONE`` risk ends with when single
    roles have a TimeZone default of their own (the migration user's included), without its
    leading space; empty when none does. For Cut over, which repeats it beside the
    ``SET TIME ZONE`` it gives for the database's zone. Pure."""
    return _pg_role_zones(settings).strip()


def _pg_role_zones_shift(settings: "dict[str, str]") -> bool:
    """Whether a role's own TimeZone default names a zone other than UTC."""
    from dsql_migrator.core.source_time_zone import resolve_source_zone

    return any(
        resolve_source_zone({"TimeZone": value}, SourceType.POSTGRES).kind != "utc"
        for login in (False, True)
        for _scope, value in _pg_single_role_zones(settings, login=login)
    )


def _mysql_time_zone_item(inventory: SourceInventory, zone: "SourceZone") -> AssessmentItem:
    from dsql_migrator.core.converter import zoned_default_columns
    from dsql_migrator.core.source_time_zone import views_reading_the_clock

    if not zone.shifts:
        assumes = (
            "Schema Conversion assumes UTC: a DATETIME column's clock default becomes DEFAULT "
            "(now() AT TIME ZONE 'UTC'), and the views' NOW() and CURDATE() read the "
            "session's clock (UTC on Aurora DSQL unless the session sets another zone). Full "
            "Load and CDC copy DATETIME values unchanged."
        )
        if zone.setting.startswith("time_zone 'SYSTEM'"):
            risk = (
                f"The source runs in the server's own time zone ({zone.setting}), which MySQL "
                "reports by its abbreviation: that names no single zone, and daylight saving "
                "may change it, so " + assumes
            )
        else:
            risk = (
                f"The source's time zone ({zone.setting}) is not a zone name or a fixed offset "
                "the conversion can write, so " + assumes
            )
        return _database_item(
            object_name="time_zone",
            rule_id=SOURCE_TIME_ZONE_RULE_ID,
            risk=risk,
            recommendation=(
                "If the source runs in a zone other than UTC ("
                + (
                    "SELECT @@SESSION.time_zone, @@system_time_zone as the application's user"
                    if "init_connect" in zone.setting
                    else "SELECT @@GLOBAL.time_zone, @@system_time_zone"
                )
                + "), edit those defaults and views in Schema Conversion to "
                "name it (now() AT TIME ZONE 'Area/City'), and have the application run SET "
                "TIME ZONE 'Area/City' on every new Aurora DSQL connection."
            ),
            effort=None,
            advisory=True,
        )
    columns = [
        f"{table.name}.{name}"
        for table in inventory.tables
        for name in zoned_default_columns(table, zone, is_postgres=False)
    ]
    views = views_reading_the_clock(inventory.views, SourceType.MYSQL)
    written = (
        f"a DATETIME column's clock default becomes DEFAULT {zone.clock_sql()}, a DATE or "
        "TIME column's its date or time of day, and a TIMESTAMP column's CURDATE() the "
        f"instant that zone's date begins, as MySQL stores it ({_counted(columns, 'column')})"
        if columns
        else "no column default reads the clock"
    )
    if views:
        written += (
            ", and the views' NOW(), SYSDATE(), CURDATE() and CURTIME() read that zone's "
            f"clock ({_counted(views, 'view')})"
        )
    if any(not view.unsupported_kind for view in inventory.views):
        # G157: what a view reads in the session's zone in MySQL is read in the source's.
        written += (
            "; the views read FROM_UNIXTIME() and a TIMESTAMP column's date, time and text "
            "(DATE(), HOUR(), DATE_FORMAT() ...) in that zone too, and compare that zone's "
            "clock with a TIMESTAMP column as the instant it names there, as MySQL does"
        )
    offset_note = (
        f"; written as the string '{zone.zone}', the offset would be read as a POSIX zone, "
        "west of UTC"
        if zone.kind == "offset"
        else ""
    )
    return _database_item(
        object_name="time_zone",
        rule_id=SOURCE_TIME_ZONE_RULE_ID,
        risk=(
            f"The source runs in time zone {zone.label} ({zone.setting}"
            f"{_zone_link_note(zone)}). MySQL's NOW(), CURRENT_TIMESTAMP, CURDATE() and "
            "CURTIME() return that zone's wall clock, and "
            "DATETIME, DATE and TIME columns store it as it is; Full Load and CDC copy those "
            "values unchanged. An Aurora DSQL session runs in UTC unless it sets another "
            "zone, so Schema Conversion writes the source's zone where the schema reads the "
            f"clock: {written}. TIMESTAMP columns hold instants and keep DEFAULT now(), and "
            "UTC_TIMESTAMP() and UTC_DATE() stay UTC."
        ),
        recommendation=(
            "An application that relies on the session's time zone -- NOW(), "
            "CURRENT_TIMESTAMP or CURDATE() written into DATETIME or DATE columns, or "
            "compared with them -- gets UTC on Aurora DSQL: have it run "
            f"{zone.set_statement()} on every new connection (Aurora DSQL allows "
            f"it{offset_note}), or write the zone explicitly ({_zone_clock_text(zone)}). Test "
            "those statements on Aurora DSQL before cut over; the Query Converter writes them "
            "for the session's zone."
        ),
        effort=EffortLevel.SIMPLE,
    )


def _pg_time_zone_item(inventory: SourceInventory, zone: "SourceZone") -> AssessmentItem:
    from dsql_migrator.core.converter import zoned_default_columns
    from dsql_migrator.core.source_time_zone import views_reading_the_clock

    roles = _pg_role_zones(inventory.server_settings)
    if not zone.shifts:
        assumes = (
            "Schema Conversion assumes UTC: a clock default on a timestamp without time "
            "zone, date or time column is carried as written and computes in the session's "
            "zone (UTC on Aurora DSQL unless the session sets another). Full Load and CDC "
            "copy those values unchanged."
        )
        reread = ""
        login = _pg_single_role_zones(inventory.server_settings, login=True)
        if "TimeZone" not in inventory.server_settings and login:
            # G164: the session Evaluation reads it with gets the migration user's own
            # default, which outranks the database's and the parameter group's.
            own = "; ".join(f"{scope} '{value}'" for scope, value in login)
            risk = (
                f"The migration user has a TimeZone default of its own ({own}), which is "
                "what its own sessions get: it hides the source's default -- the zone an "
                "application role without such a default gets -- so " + assumes
            )
            roles = _pg_role_zones(inventory.server_settings, login=False)
        elif not zone.setting:
            reread = "Re-run Evaluation to read it. "
            risk = (
                "The source's default TimeZone could not be read (the short connection "
                "Evaluation opens to read it failed), so " + assumes
            )
        else:
            risk = (
                f"The source's default time zone ({zone.setting}) is not a zone name or a fixed "
                "offset the conversion can write (such as a POSIX rule with a daylight-saving "
                "part, or localtime, the server's local zone), so " + assumes
            )
        return _database_item(
            object_name="TimeZone",
            rule_id=SOURCE_TIME_ZONE_RULE_ID,
            risk=risk + roles,
            recommendation=(
                reread
                + "If the source runs in a zone other than UTC (SHOW TimeZone in a new "
                "session of the application's role), edit those defaults in Schema Conversion "
                "to name it (now() AT TIME ZONE 'Area/City'), and have the application run "
                "SET TIME ZONE 'Area/City' on every new Aurora DSQL connection."
            ),
            effort=None,
            advisory=True,
        )
    from dsql_migrator.core.converter import unzoned_clock_default_columns

    columns = [
        f"{table.name}.{name}"
        for table in inventory.tables
        for name in zoned_default_columns(table, zone, is_postgres=True)
    ]
    # G184: the clock defaults it does not rewrite are named too, not taken for written.
    carried = [
        f"{table.name}.{name}"
        for table in inventory.tables
        for name in unzoned_clock_default_columns(table, zone)
    ]
    views = views_reading_the_clock(inventory.views, SourceType.POSTGRES)
    written = (
        f"DEFAULT now() on a timestamp column becomes DEFAULT {zone.clock_sql()}, on a date "
        f"or time column its date or time of day ({_counted(columns, 'column')})"
        if columns
        else "no column default reads the clock" if not carried
        else "none is one it rewrites"
    )
    as_written = (
        " Other clock defaults on such columns -- clock arithmetic (now() + '1 day'::interval, "
        "CURRENT_DATE + 1), date_trunc(..., now(), zone) and the like -- are carried as "
        "written, so they compute in the session's zone, UTC on Aurora DSQL unless it sets "
        f"another ({_counted(carried, 'column')})."
        if carried
        else ""
    )
    viewed = (
        " Views are carried as PostgreSQL deparsed them, so a view that reads the clock "
        f"computes in the session's zone ({_counted(views, 'view')})."
        if views
        else ""
    )
    offset_note = (
        f"; written as the string '{zone.zone}', the offset would be read as a POSIX zone, "
        "west of UTC"
        if zone.kind == "offset"
        else ""
    )
    return _database_item(
        object_name="TimeZone",
        rule_id=SOURCE_TIME_ZONE_RULE_ID,
        risk=(
            f"The source's default time zone is {zone.label} ({zone.setting}, what a new "
            "session gets when neither its role nor the client sets one"
            f"{_zone_link_note(zone)}). now(), "
            "CURRENT_TIMESTAMP, "
            "LOCALTIMESTAMP and CURRENT_DATE give that zone's wall clock where a timestamp "
            "without time zone, date or time column stores them; Full Load and CDC copy those "
            "values unchanged. An Aurora DSQL session runs in UTC unless it sets another "
            "zone, so Schema Conversion writes the source's zone into those columns' clock "
            f"defaults: {written}; timestamp with time zone columns hold instants and keep "
            f"theirs.{as_written}{viewed}{roles}"
        ),
        recommendation=(
            "An application that relies on the session's time zone -- now() or CURRENT_DATE "
            "written into such columns, or compared with them -- gets UTC on Aurora DSQL: "
            f"have it run {zone.set_statement()} on every new connection (Aurora DSQL "
            f"allows it{offset_note}), or write the zone explicitly ({_zone_clock_text(zone)})."
            + (
                " Edit the clock defaults carried as written in Schema Conversion to name the "
                f"zone ({zone.clock_sql()} for now()) before applying, or rely on that SET "
                "TIME ZONE."
                if carried
                else ""
            )
            + (
                " Review the views listed: where one depends on the zone, write it there in "
                "the view's target DDL before applying, or rely on that SET TIME ZONE."
                if views
                else ""
            )
        ),
        effort=EffortLevel.SIMPLE,
    )


def check_mysql_time_zone(
    inventory: SourceInventory, target_inventory: Optional[TargetInventory] = None
) -> list[AssessmentItem]:
    """The source's time zone (G149), from its GLOBAL ``time_zone`` -- or the one its
    init_connect sets for the application's sessions (G161): in a zone other than UTC,
    what Schema Conversion writes in it -- DATETIME / DATE / TIME clock defaults, the views'
    NOW() / CURDATE() / CURTIME() -- and what the application has to do (MANUAL); a zone it
    could not read or tell, that the conversion assumes UTC (an advisory note). Nothing for
    UTC, nor when ``time_zone`` was not read (a failed read, or a report from before
    Evaluation read the settings), like the other setting checks."""
    from dsql_migrator.core.source_time_zone import resolve_source_zone

    if "time_zone" not in inventory.server_settings:
        return []
    zone = resolve_source_zone(inventory.server_settings, SourceType.MYSQL)
    return [] if zone.kind == "utc" else [_mysql_time_zone_item(inventory, zone)]


def check_postgres_time_zone(
    inventory: SourceInventory, target_inventory: Optional[TargetInventory] = None
) -> list[AssessmentItem]:
    """:func:`check_mysql_time_zone` for a PostgreSQL source's default ``TimeZone``: the clock
    defaults of timestamp without time zone / date / time columns, the views that read the
    clock (carried as deparsed, so listed for review), the roles with a zone of their own.
    Its own connection reads the TimeZone, so a read that captured the ALTER DATABASE /
    ALTER ROLE defaults but not it says so; one that captured nothing says nothing. The
    migration user's own ALTER ROLE default is never taken for the source's (G164: it hides
    the default, which is then unknown unless an ALTER DATABASE / ALTER ROLE ALL one names
    it), and a UTC default with a role of another zone gets an advisory note naming it."""
    from dsql_migrator.core.source_time_zone import resolve_source_zone

    if not inventory.server_settings:
        return []
    zone = resolve_source_zone(inventory.server_settings, SourceType.POSTGRES)
    if zone.kind != "utc":
        return [_pg_time_zone_item(inventory, zone)]
    if not _pg_role_zones_shift(inventory.server_settings):
        return []
    # UTC by default, but a role with a zone of its own (G164): an application that
    # connects as it writes that zone's wall clock, which the UTC conversion does not.
    return [
        _database_item(
            object_name="TimeZone",
            rule_id=SOURCE_TIME_ZONE_RULE_ID,
            risk=(
                f"The source's default time zone is UTC ({zone.setting}), so Schema "
                "Conversion writes clock defaults in UTC."
                + _pg_role_zones(inventory.server_settings)
            ),
            recommendation=(
                "If the application connects as one of those roles, edit the clock defaults "
                "of timestamp without time zone, date and time columns in Schema Conversion "
                "to name its zone (now() AT TIME ZONE 'Area/City'), and have the application "
                "run SET TIME ZONE 'Area/City' on every new Aurora DSQL connection."
            ),
            effort=None,
            advisory=True,
        )
    ]


def default_inventory_rules(
    source_type: SourceType = SourceType.MYSQL,
) -> list[InventoryRule]:
    """Return the default inventory-level (cluster-wide) checks for ``source_type``.

    ``check_multiple_source_databases`` is MySQL-only: a PostgreSQL source is
    introspected SCHEMA-qualified (``schema.table``), and its multiple schemas live
    within one database, which Aurora DSQL supports and this tool migrates
    schema-qualified automatically -- so the "spans N databases" note is meaningless
    for a PG source. The database-level limits (tables, schemas, views per database)
    apply to every engine. The server-setting checks (sql_mode and the zero / invalid dates
    it lets in -- G150, which also reads the columns' DEFAULTs --,
    explicit_defaults_for_timestamp, the auto_increment step) read MySQL settings; the
    time zone check reads each engine's (G149).
    """
    if source_type is SourceType.POSTGRES:
        return [
            check_table_count,
            check_pg_schema_count,
            check_view_count,
            check_postgres_extensions,
            check_postgres_database_collation,
            check_postgres_time_zone,
        ]
    return [
        check_multiple_source_databases,
        check_table_count,
        check_schema_count,
        check_view_count,
        check_mixed_case_identifiers,
        check_mysql_sql_mode,
        check_mysql_zero_dates,
        check_mysql_explicit_defaults_for_timestamp,
        check_mysql_auto_increment_step,
        check_mysql_time_zone,
    ]


def default_rules(source_type: SourceType = SourceType.MYSQL) -> list[Rule]:
    """Return the default, ordered list of compatibility rules for ``source_type``.

    The order is significant: it breaks ties when several rules of equal
    severity match the same object. Many rules inspect source-engine column types
    (ENUM/SET, TINYINT(1), BIT, YEAR, ...) or MySQL-specific features, so the list
    is source-engine-specific. Only MySQL is defined so far; PostgreSQL rules arrive
    with PostgreSQL-source support, so an unsupported source type raises rather than
    silently applying MySQL rules to it.
    """
    if source_type is SourceType.POSTGRES:
        # PostgreSQL rules live in their own module (see assessor_postgres); imported
        # lazily so that module can import the shared rule classes from here.
        from dsql_migrator.core.assessor_postgres import default_rules as _pg_rules

        return _pg_rules()
    if source_type is not SourceType.MYSQL:
        raise NotImplementedError(
            f"No default assessment rules for source type {source_type!r} yet."
        )
    return [
        ForeignKeyRule(),
        CheckConstraintRule(),
        CascadeForeignKeyRule(),
        CdcTopicNameRule(),
        TriggerRule(),
        ProcedureRule(),
        EventRule(),
        AutoIncrementRule(),
        NoPrimaryKeyRule(),
        ByteaKeyRule(),
        CaseInsensitiveCollationRule(),
        PartitionedTableRule(),
        SpatialTypeRule(),
        TooManyColumnsRule(),
        TooManyIndexesRule(),
        TooManyKeyColumnsRule(),
        NameCollisionRule(),
        IdentifierLengthRule(),
        OversizedLobRule(),
        DecimalPrecisionRule(),
        EnumSetRule(),
        TinyIntBooleanRule(),
        BitTypeRule(),
        YearTypeRule(),
        TimeTypeRule(),
        expression_index_rule(),
        default_dropped_rule(),
        GeneratedColumnRule(),
        AutoUpdateTimestampRule(),
        UnsupportedIndexTypeRule(),
        ViewDefinitionUnreadableRule(),
        MySqlViewConversionRule(),
        ViewCompatibilityRule(),
    ]


# ---------------------------------------------------------------------------
# Assessment engine
# ---------------------------------------------------------------------------


def _inventory_objects(inventory: SourceInventory) -> list[ObjectKey]:
    """Return the ordered, canonical list of objects to classify.

    Tables first, then views, triggers, and routines, preserving inventory
    order. This is the exact set over which Property 8 must hold.
    """
    objects: list[ObjectKey] = []
    objects.extend(ObjectKey(KIND_TABLE, table.name) for table in inventory.tables)
    objects.extend(ObjectKey(KIND_VIEW, view.name) for view in inventory.views)
    objects.extend(
        ObjectKey(KIND_TRIGGER, trigger.name) for trigger in inventory.triggers
    )
    objects.extend(
        ObjectKey(_routine_kind(routine), routine.name)
        for routine in inventory.routines
    )
    objects.extend(
        ObjectKey(KIND_EVENT, event.name) for event in inventory.events
    )
    return objects


def _aggregate(key: ObjectKey, findings: list[Finding]) -> AssessmentItem:
    """Collapse all findings for one object into a single assessment item.

    The most severe classification among the object's REAL GAPS governs the item;
    risks and recommendations of every matched rule are combined so no finding is
    lost. An object with no findings -- or whose findings are ALL advisory
    (``RECOMMENDATION``, e.g. a preserved foreign key or an AUTO_INCREMENT
    throughput note) -- is classified ``AUTO``, since advisory findings report no
    defect and require no work (the advice is still surfaced as a ``RECOMMENDED``
    concern).
    """
    if not findings:
        return AssessmentItem(
            object_name=key.name,
            rule_id="COMPATIBLE",
            classification=Classification.AUTO,
            risk="",
            recommendation="No DSQL compatibility issues detected.",
            effort=None,
            kind=key.kind.upper(),
        )

    # Order: real gaps before advice, then by descending severity. A stable sort keeps
    # rule declaration order for ties.
    #
    # Advice sinks to the bottom regardless of its classification. Sorting by severity
    # alone interleaved them -- an advisory MANUAL finding landed above a genuine MANUAL
    # gap purely by declaration order, so the reader met an optional throughput note
    # before the foreign key they actually have to deal with. What must be acted on now
    # belongs first; "you could also tune this" belongs last.
    ordered = sorted(
        findings,
        key=lambda f: (
            f.note_kind is ConversionNoteKind.RECOMMENDATION,
            -_SEVERITY[f.classification],
        ),
    )
    # The governing rule is therefore a real gap whenever the object has one, so the row
    # header never advertises an optional recommendation as the object's headline.
    governing = ordered[0]
    # Keep each finding as its own concern, paired with ITS recommendation. The joined
    # strings below stay for back-compat and flat CSV-style exports, but a table that
    # matches five rules produced one 400-character run-on sentence in which no risk was
    # matched to its own fix -- so anything rendering to a human uses `concerns`.
    concerns = [
        AssessmentConcern(
            rule_id=f.rule_id,
            classification=f.classification,
            risk=f.risk,
            recommendation=f.recommendation,
            effort=f.effort,
            note_kind=f.note_kind,
        )
        for f in ordered
    ]
    risk = "; ".join(f.risk for f in ordered if f.risk)
    recommendation = "; ".join(f.recommendation for f in ordered if f.recommendation)
    # The most demanding effort across REAL GAPS governs the estimate -- advisory
    # findings are excluded. Effort answers "how much work must I do to migrate this
    # object", and optional throughput advice is not work the migration requires: a
    # table needing only a foreign-key workaround (SIMPLE, under two hours) was being
    # reported as MEDIUM (two to six) purely because it also carried the AUTO_INCREMENT
    # recommendation, inflating the estimate for the most common table shape there is.
    # Advisory findings keep their own per-concern effort, so the cost of taking the
    # advice is still visible on the finding itself.
    gap_findings = [
        f for f in findings if f.note_kind is not ConversionNoteKind.RECOMMENDATION
    ]
    gap_efforts = [f.effort for f in gap_findings if f.effort is not None]
    # An object whose findings are ALL advisory has no required work, so it carries no
    # effort at all rather than borrowing the advice's estimate.
    effort = max(gap_efforts, key=lambda e: _EFFORT_ORDER[e]) if gap_efforts else None
    # ...and for the SAME reason it is classified AUTO, not by the advisory finding's
    # (MANUAL) severity. An advisory finding (a foreign key, an AUTO_INCREMENT throughput
    # note) reports NO defect -- the object converts automatically -- so an object with
    # only advisory findings is AUTO, mirroring the effort rule above. Leaving it MANUAL
    # produced a "MANUAL with no effort" object that read as AUTO/Recommended in the
    # object list (which labels advisory findings RECOMMENDED) but as "Review needed" in
    # every count derived from ``classification`` (report, chart, summary, score) -- the
    # two disagreed on the same table. The advice is still surfaced as a RECOMMENDED
    # concern below, so nothing is silently marked compatible (Property 8 holds).
    classification = governing.classification if gap_findings else Classification.AUTO
    return AssessmentItem(
        object_name=key.name,
        rule_id=governing.rule_id,
        classification=classification,
        risk=risk,
        recommendation=recommendation,
        effort=effort,
        kind=key.kind.upper(),
        concerns=concerns,
    )


class CompatibilityAssessor:
    """Classifies inventory objects as AUTO / MANUAL / UNSUPPORTED (Req 2)."""

    def __init__(
        self,
        rules: list[Rule] | None = None,
        *,
        inventory_rules: list[InventoryRule] | None = None,
        source_type: SourceType = SourceType.MYSQL,
    ) -> None:
        """Create an assessor.

        ``rules`` overrides the per-object rule list, enabling extension or
        customization. The order of the rules breaks classification ties.
        ``inventory_rules`` overrides the cluster/database-wide checks (e.g.
        multiple source databases, table-count limit) that produce findings not
        tied to a single object. ``source_type`` selects the default rule set for the
        source engine (MySQL vs PostgreSQL) when ``rules`` is not given.
        """
        self._rules: list[Rule] = (
            list(rules) if rules is not None else default_rules(source_type)
        )
        self._inventory_rules: list[InventoryRule] = (
            list(inventory_rules)
            if inventory_rules is not None
            else default_inventory_rules(source_type)
        )

    def assess(
        self,
        inventory: SourceInventory,
        target_inventory: Optional[TargetInventory] = None,
    ) -> AssessmentReport:
        """Assess ``inventory`` and return a complete report.

        Guarantees Property 8: every inventory object appears in exactly one
        per-object :class:`AssessmentItem`, so no object is left unclassified.
        Inventory-level (cluster/database-wide) checks may append additional
        items (kind ``DATABASE``) that are not tied to a single object.
        ``target_inventory`` is the browsed target catalog, when the caller has one:
        the database-level limits then count what the target database will hold after
        the migration, not only what the source brings.
        """
        findings_by_object: dict[ObjectKey, list[Finding]] = defaultdict(list)
        for rule in self._rules:
            for finding in rule.evaluate(inventory):
                findings_by_object[finding.object].append(finding)

        items = [
            _aggregate(key, findings_by_object.get(key, []))
            for key in _inventory_objects(inventory)
        ]
        for inventory_rule in self._inventory_rules:
            items.extend(inventory_rule(inventory, target_inventory))
        return AssessmentReport.from_items(items)


# Report export -- the text / JSON / HTML forms of a finished report, the importance
# order and the per-kind chart they share with the Evaluation screen -- is
# core/assessment_report.py (A8): it renders, this module judges. Re-exported -- every
# name, private ones too -- so every `from dsql_migrator.core.assessor import ...` (the
# UI's, the tests') resolves unchanged.
from dsql_migrator.core.assessment_report import (  # noqa: E402,F401
    importance_order,
    render_text_report,
    export_report,
    classification_stats_by_kind,
    render_html_report,
    _attention_share,
    _HTML_CLASS_COLOR,
    _HTML_ADVISORY_COLOR,
    _CHART_ORDER,
    _CLASS_CHART_LABELS,
    _CHART_CLASS_COLORS,
    REPORT_BASE_CSS,
    _render_html_chart,
    _render_target_html_section,
)


__all__ = [
    "ObjectKey",
    "Finding",
    "Rule",
    "ForeignKeyRule",
    "TriggerRule",
    "ProcedureRule",
    "EventRule",
    "TRIGGER_TIMING",
    "trigger_finding_texts",
    "truncate_trigger_finding_texts",
    "SOURCE_OFF_TRIGGER_ADVICE",
    "source_off_trigger_finding_texts",
    "trigger_finding_parts",
    "routine_finding_texts",
    "unsupported_routine_finding_texts",
    "routine_finding_parts",
    "event_finding_texts",
    "routine_noun",
    "AutoIncrementRule",
    "NoPrimaryKeyRule",
    "ByteaKeyRule",
    "CaseInsensitiveCollationRule",
    "PartitionedTableRule",
    "SpatialTypeRule",
    "TooManyColumnsRule",
    "NameCollisionRule",
    "CdcTopicNameRule",
    "CDC_TOPIC_NAME_RULE_ID",
    "cdc_topic_name_findings",
    "IdentifierLengthRule",
    "OversizedLobRule",
    "DecimalPrecisionRule",
    "EnumSetRule",
    "TinyIntBooleanRule",
    "BitTypeRule",
    "YearTypeRule",
    "GeneratedColumnRule",
    "AutoUpdateTimestampRule",
    "ON_UPDATE_TRIGGER_ADVICE",
    "UnsupportedIndexTypeRule",
    "ViewCompatibilityRule",
    "InventoryRule",
    "check_multiple_source_databases",
    "check_pg_schema_count",
    "check_schema_count",
    "check_table_count",
    "check_view_count",
    "DSQL_DATABASE_LIMITS",
    "default_inventory_rules",
    "catalog_changed_items",
    "DOTTED_SCHEMA_RULE_ID",
    "dotted_schema_findings",
    "check_mixed_case_identifiers",
    "check_mysql_time_zone",
    "check_postgres_time_zone",
    "SOURCE_TIME_ZONE_RULE_ID",
    "pg_role_zones_note",
    "pg_unindexable_column_rule",
    "pg_exclusion_constraint_rule",
    "pg_temporal_key_rule",
    "pg_deferrable_key_rule",
    "pg_not_enforced_foreign_key_rule",
    "foreign_key_clauses_kept",
    "default_dropped_rule",
    "importance_order",
    "default_rules",
    "CompatibilityAssessor",
    "render_text_report",
    "render_html_report",
    "export_report",
    "classification_stats_by_kind",
    "KIND_LABELS",
    "kind_label",
    "KIND_TABLE",
    "KIND_VIEW",
    "KIND_TRIGGER",
    "KIND_ROUTINE",
    "KIND_PROCEDURE",
    "KIND_FUNCTION",
    "KIND_DATABASE",
    "KIND_EVENT",
    "KIND_SEQUENCE",
    "PG_CATALOG_UNREAD_RULE_ID",
    "PG_CATALOG_CHECKED_RULE_ID",
    "PG_DATABASE_COLLATION_RULE_ID",
    "PG_EXTENSION_UNSUPPORTED_RULE_ID",
    "PG_ROW_LEVEL_SECURITY_RULE_ID",
    "PG_STANDALONE_SEQUENCE_RULE_ID",
    "carry_probe_results",
    "with_object_findings",
]
