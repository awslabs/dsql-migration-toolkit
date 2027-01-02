# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Shared data models for the migration engine.

These Pydantic v2 models are the common vocabulary used across the engine
components (introspection, assessment, conversion, migration, validation) and
the UI. They validate untrusted input (Requirement 9.4) and never carry
plaintext credentials: a password is held in memory beside a connection model, as
a :class:`~dsql_migrator.config.SecretValue`, never on it (Requirement 9.2 /
Property 7).

Concrete engine behavior is implemented in later tasks; this module only defines
the data contracts.
"""

from __future__ import annotations

import re
from datetime import datetime
from enum import Enum
from typing import Any, Iterable, Literal, Optional

from pydantic import BaseModel, ConfigDict, Field

from dsql_migrator.core.pg_names import pg_fold_unquoted

# ---------------------------------------------------------------------------
# Connection configuration
# ---------------------------------------------------------------------------


class SourceType(str, Enum):
    """Which source database engine a migration reads from (always read-only).

    ``MYSQL`` (RDS/Aurora MySQL) is the original and default engine; ``POSTGRES``
    (RDS/Aurora PostgreSQL) is the second source type. The value selects the
    source-reading dialect -- driver, identifier quoting, system schemas, snapshot
    SQL, type handling -- via ``core.source_dialect.dialect_for``.
    """

    MYSQL = "mysql"
    POSTGRES = "postgres"


class SourceConnectionConfig(BaseModel):
    """Connection settings for the source database (RDS/Aurora MySQL or PostgreSQL).

    Credentials are not stored here: the password is held in memory beside this
    model, as a :class:`~dsql_migrator.config.SecretValue` handed to the engine
    factory, and ``username`` is non-secret. This keeps the model safe to serialize
    and log. ``source_type`` selects the source engine (default MySQL) and drives the
    source-reading dialect.
    """

    model_config = ConfigDict(extra="forbid")

    source_type: SourceType = Field(
        default=SourceType.MYSQL,
        description="Source database engine; selects the source-reading dialect.",
    )
    host: str = Field(min_length=1, description="Source database host.")
    port: int = Field(default=3306, ge=1, le=65535, description="Source port.")
    database: Optional[str] = Field(
        default=None,
        description=(
            "Source database/schema name. Optional for a connection test; "
            "required before introspection selects objects."
        ),
    )
    username: Optional[str] = Field(default=None, description="Non-secret username.")
    # Left OUT of the payload while False, so an older build (extra="forbid") still loads it.
    require_tls: bool = Field(
        default=False,
        description=(
            "Refuse an unencrypted source connection. False: TLS when the server offers it."
        ),
        exclude_if=lambda v: not v,
    )


class ConnectionResult(BaseModel):
    """Outcome of a connection check.

    ``detail`` is a human-readable, log-safe message describing success or the
    failure reason. No text here may contain plaintext credentials
    (Requirement 1.4 / 9.2 / Property 7).
    """

    model_config = ConfigDict(extra="forbid")

    success: bool
    detail: str = ""
    header: str = Field(
        default="", description="On a failure: what happened, as a short header."
    )
    body: str = Field(default="", description="On a failure: what to do next.")
    driver_text: str = Field(
        default="",
        description="On a failure that ``body`` explains: the driver's own text, redacted.",
    )
    server_version: Optional[str] = Field(
        default=None,
        description=(
            "Raw source server version string read on a successful source test, in "
            "the engine's own format (MySQL VERSION(), e.g. '8.0.mysql_aurora.3.04.0'; "
            "PostgreSQL version()). None for the target or on failure."
        ),
    )
    engine_version: Optional[str] = Field(
        default=None,
        description=(
            "Clean base-engine version read on a successful source test (MySQL "
            "community patch from @@innodb_version, e.g. '8.0.42'; PostgreSQL "
            "server_version, e.g. '16.4'). None when unavailable."
        ),
    )
    aurora_version: Optional[str] = Field(
        default=None,
        description=(
            "Aurora-managed engine version read on a successful source test (Aurora "
            "MySQL from @@aurora_version, e.g. '3.07.1'; Aurora PostgreSQL from "
            "aurora_version()). None for RDS/community sources, the target, or on "
            "failure."
        ),
    )


class TargetConnectionConfig(BaseModel):
    """Connection settings for the target Aurora DSQL cluster.

    DSQL uses short-lived IAM tokens instead of passwords, so no credential value
    is stored. The token is generated at connect time in a later task.
    """

    model_config = ConfigDict(extra="forbid")

    cluster_endpoint: str = Field(min_length=1, description="DSQL cluster endpoint.")
    region: str = Field(min_length=1, description="AWS region of the cluster.")
    database: str = Field(default="postgres", description="DSQL database name.")
    username: str = Field(default="admin", description="DSQL database role.")


# ---------------------------------------------------------------------------
# Source schema inventory
# ---------------------------------------------------------------------------


class ColumnDef(BaseModel):
    """A single column in a source table."""

    model_config = ConfigDict(extra="forbid")

    name: str = Field(min_length=1)
    mysql_type: str = Field(min_length=1)
    nullable: bool = True
    default: Optional[str] = None
    collation: Optional[str] = None
    generated: bool = Field(
        default=False,
        description=(
            "True for a generated/computed column: MySQL VIRTUAL/STORED, or a "
            "PostgreSQL GENERATED ALWAYS AS (...) STORED column."
        ),
    )
    identity: bool = Field(
        default=False,
        description=(
            "True for a PostgreSQL GENERATED {ALWAYS|BY DEFAULT} AS IDENTITY column "
            "(pg_attribute.attidentity in 'a'/'d'). Needed as its OWN flag because such a "
            "column has NO pg_attrdef default at all -- so the serial/nextval spelling "
            "cannot stand in for it, and keying value-generation checks on ``default`` "
            "alone silently missed the PG10+ RECOMMENDED spelling."
        ),
    )
    generated_expression: Optional[str] = Field(
        default=None,
        description=(
            "The expression a PostgreSQL generated column computes (from pg_attrdef via "
            "pg_get_expr), or None when unknown. For a STORED column it IS emitted into "
            "the target DDL: Aurora DSQL supports STORED generated columns and maintains "
            "them (live-verified -- CREATE accepted, the value computed on INSERT and "
            "recomputed on UPDATE, pg_attribute.attgenerated='s', and an INSERT that "
            "supplies a value rejected). It used to be discarded on the claim that 'Aurora "
            "DSQL has no generated columns', which was simply false. A MySQL source never "
            "populates this -- its expression is MySQL syntax, kept apart in "
            "``mysql_generated_expression`` -- which is why a MySQL generated column still "
            "cannot be preserved."
        ),
    )
    mysql_generated_expression: Optional[str] = Field(
        default=None,
        exclude_if=lambda v: not v,
        description=(
            "The expression a MySQL generated column computes, as MySQL prints it "
            "(information_schema.COLUMNS.GENERATION_EXPRESSION): shown with the "
            "GENERATED_COLUMN finding and in the source DDL, NEVER emitted. Its own field "
            "because every source-neutral reader of ``generated_expression`` (the CDC "
            "capture, Full Load's generated-column read, the exclusion overlay) takes a "
            "value there for a PostgreSQL expression Aurora DSQL computes."
        ),
    )
    generated_kind: Optional[str] = Field(
        default=None,
        description=(
            "Which generated-column kind the source uses -- 'STORED' or 'VIRTUAL' (from "
            "pg_attribute.attgenerated 's'/'v') -- or None when unknown/not generated. The "
            "kind decides the outcome, so it cannot stay collapsed into the ``generated`` "
            "boolean: Aurora DSQL supports STORED and rejects VIRTUAL (syntax error), and "
            "VIRTUAL cannot be logically replicated at all. Same shape as "
            "``identity_generation``, added for the same reason."
        ),
    )
    identity_generation: Optional[str] = Field(
        default=None,
        description=(
            "Which identity spelling the source column uses -- 'ALWAYS' or 'BY DEFAULT' "
            "(from pg_attribute.attidentity 'a'/'d') -- or None when unknown/not an "
            "identity. ``identity`` above is the boolean every gate keys on; this keeps "
            "the variant the collector already read and used to discard, so the rendered "
            "SOURCE DDL can reproduce the real clause instead of inventing one. The "
            "distinction is user-visible: ALWAYS REJECTS an explicit INSERT value unless "
            "OVERRIDING SYSTEM VALUE is given, BY DEFAULT accepts it."
        ),
    )
    auto_update_timestamp: bool = Field(
        default=False,
        description="True when the column uses ON UPDATE CURRENT_TIMESTAMP.",
    )
    default_is_expression: bool = Field(
        default=False,
        description=(
            "True when ``default`` is a MySQL EXPRESSION (function call, computed "
            "expression, CURRENT_TIMESTAMP) rather than a literal value. Sourced from "
            "information_schema EXTRA's DEFAULT_GENERATED flag, because COLUMN_DEFAULT "
            "arrives unquoted -- so a literal string 'uuid()' and the call uuid() are "
            "otherwise indistinguishable."
        ),
    )
    type_kind: Optional[str] = Field(
        default=None,
        description=(
            "Which KIND of type ``mysql_type`` names, for a PostgreSQL USER-DEFINED type: "
            "'enum' | 'composite' | 'domain' | 'range' (from pg_type.typtype 'e'/'c'/'d'/"
            "'r'), or None for a built-in/base type. ``format_type`` returns only the "
            "type's NAME for a user-defined type, so without this the tool could not tell "
            "an enum from a composite from a domain and every message had to hedge across "
            "all three -- while the outcomes differ completely (Aurora DSQL has no CREATE "
            "TYPE, so an enum/composite/range cannot exist there, but it DOES support "
            "CREATE DOMAIN). Note that 'enum' is a KIND, not a type name: PostgreSQL has "
            "no type spelled ``enum`` (``CREATE TABLE t (c enum)`` fails with 'type \"enum\" "
            "does not exist'), so a message must say \"a user-defined enumerated type\", "
            "never \"the type 'enum'\"."
        ),
    )
    enum_labels: tuple[str, ...] = Field(
        default=(),
        description=(
            "A PostgreSQL enumerated type's allowed values, in the type's own sort order "
            "(pg_enum.enumsortorder). Empty for any other kind. This is the ONE thing the "
            "operator needs to remodel the column (a CHECK over these labels, or a DOMAIN "
            "with the same list), and the tool used to tell them to go and find it in the "
            "source while the catalog had it one join away. The ORDER matters: it is what "
            "ORDER BY on an enum column follows, and it is NOT alphabetical."
        ),
    )
    base_type: Optional[str] = Field(
        default=None,
        description=(
            "The UNDERLYING type when ``mysql_type`` names a wrapper the source reports "
            "instead of the storage type -- today a PostgreSQL DOMAIN, whose "
            "``format_type`` is the domain's own NAME. Read decisions must follow this, "
            "not the wrapper: PostgreSQL still describes the result with the BASE type's "
            "OID, so psycopg applies the base type's loader. A domain over jsonb was "
            "therefore read NATIVELY -- collapsing a JSON literal ``null`` to SQL NULL -- "
            "and a domain over interval lost months/years to days, both silently, because "
            "the text-cast rule matched the domain name and found no jsonb/interval. "
            "For a domain over a domain it is the type the chain is finally built on (see "
            "``inner_domains``). "
            "``None`` when ``mysql_type`` already IS the storage type (the normal case)."
        ),
    )
    inner_domains: tuple[str, ...] = Field(
        default=(),
        exclude_if=lambda v: not v,
        description=(
            "For a PostgreSQL domain over another domain, the domains between the column's "
            "own domain and ``base_type``, innermost first (the order they have to be "
            "created in), as ``format_type`` names them: ``('app.email',)`` for a column of "
            "``app.work_email``, a domain over ``app.email``, itself a domain over text. "
            "Empty for any other column, and then left out of the payload, so an inventory "
            "or saved session without such a column is unchanged."
        ),
    )
    domain_not_null: bool = Field(
        default=False,
        exclude_if=lambda v: not v,
        description=(
            "True for a PostgreSQL domain column when its own domain or any domain under it "
            "is NOT NULL (``pg_type.typnotnull``), so also for a NOT NULL domain over a "
            "plain type. ``nullable`` folds in the NOT NULL of the column's own domain "
            "(SQLAlchemy's reflection, one level) but not an inner domain's, so it is still "
            "True for a column whose NOT NULL is only on a domain under its own, although "
            "the source refuses a NULL in it. Left out of the payload while False."
        ),
    )
    money_text: Optional[str] = Field(
        default=None,
        exclude_if=lambda v: v is None,
        description=(
            "How the source prints -1234.50 in a PostgreSQL money column, also through a domain: "
            "``-$1,234.50`` with lc_monetary C or en_US. The CDC source connector reads money "
            "from that text. None for any other column, and then left out of the payload."
        ),
    )
    comment: Optional[str] = Field(
        default=None,
        description=(
            "MySQL COLUMN_COMMENT, if any. Not carried to Aurora DSQL (the converter "
            "does not emit COMMENT ON); captured so the conversion can warn it is dropped."
        ),
    )
    not_null_not_valid: bool = Field(
        default=False,
        exclude_if=lambda v: not v,
        description=(
            "True for a PostgreSQL 18 column whose NOT NULL constraint was added NOT VALID "
            "(``pg_constraint`` contype 'n', not ``convalidated``; G167): the source refuses a "
            "new NULL but has not checked the rows it already holds, which may be NULL. "
            "``nullable`` is True for such a column, so the target column is created without "
            "NOT NULL and Full Load can load those rows."
        ),
    )
    target_type: Optional[str] = Field(
        default=None,
        description=(
            "The APPLIED DSQL target type for this column (converter vocabulary, e.g. "
            "'boolean' / 'smallint' / 'numeric(12,2)' / 'timestamptz'), when known. Set only by "
            "Validation so its per-cell CHECKSUM renders each side by how the value was "
            "actually STORED on the target -- honoring a Schema-Conversion target-type "
            "remap (e.g. TINYINT(1) kept as smallint) instead of re-deriving the kind from "
            "the source type. None means 'use the default source-derived mapping'. Not "
            "persisted from introspection; a transient validation hint."
        ),
    )


class IndexDef(BaseModel):
    """A secondary index definition."""

    model_config = ConfigDict(extra="forbid")

    name: str = Field(min_length=1)
    columns: list[str] = Field(min_length=1)
    unique: bool = False
    index_type: Optional[str] = Field(
        default=None,
        description="MySQL index type (e.g. BTREE, FULLTEXT, SPATIAL), if known.",
    )
    prefix_lengths: dict[str, int] = Field(
        default_factory=dict,
        description=(
            "MySQL prefix-index lengths, column -> N for a ``KEY (col(N))`` prefix "
            "index. DSQL has no prefix-index equivalent, so the converter indexes the "
            "FULL column and warns; a prefixed variable-length column whose full value "
            "exceeds DSQL's key-byte limit would otherwise fail unannounced: that row's "
            "INSERT (the index is on the table before its rows load), or the CREATE INDEX "
            "ASYNC of an index built over loaded rows. Empty for a normal (non-prefix) "
            "index."
        ),
    )
    where: Optional[str] = Field(
        default=None,
        description=(
            "PostgreSQL PARTIAL-index predicate (the reflected ``postgresql_where`` "
            "clause, e.g. ``active IS true``), if any. Aurora DSQL accepts a partial "
            "index, so the converter emits it with this predicate -- unless the predicate "
            "reads a column the conversion re-types, when a non-UNIQUE index is emitted "
            "FULL and a UNIQUE one not at all, with a warning. None for a normal "
            "(non-partial) index and for every MySQL index."
        ),
    )
    method: Optional[str] = Field(
        default=None,
        description=(
            "PostgreSQL index access METHOD (the reflected ``postgresql_using``, e.g. "
            "``gin``/``gist``/``brin``/``hash``/``btree``), if known. Aurora DSQL builds "
            "only btree secondary indexes, so a non-btree method is emitted as a plain "
            "btree index and warned about (the specialized access method is lost). None "
            "when unknown and for every MySQL index."
        ),
    )
    nulls_not_distinct: bool = Field(
        default=False,
        exclude_if=lambda v: not v,
        description=(
            "True for a PostgreSQL 15+ UNIQUE index or constraint declared NULLS NOT "
            "DISTINCT (the reflected ``postgresql_nulls_not_distinct``, which SQLAlchemy "
            "reads from pg_index.indnullsnotdistinct, and reports False on PostgreSQL 13 "
            "and 14, which have no such column): one NULL key then excludes another, where "
            "a plain UNIQUE accepts any number of them. Emitted as ``CREATE UNIQUE INDEX "
            "ASYNC ... NULLS NOT DISTINCT``, which Aurora DSQL accepts. Left out of the "
            "payload while False (IndexDef is extra='forbid'), so an inventory with no such "
            "index still loads on an older build, and one from an older build loads here. "
            "One with such an index does not load on v0.1.574 or earlier (see "
            "SourceInventory.server_settings)."
        ),
    )


# One column of a PostgreSQL 15+ ``SET NULL (a, "B c")`` / ``SET DEFAULT (a)`` list as
# pg_get_constraintdef prints it (and SQLAlchemy and the catalog read keep it): quoted, or
# bare -- a name PostgreSQL folds.
_FK_SET_COLUMN = r'"(?:[^"]|"")+"|[^\s(),"]+'
_FK_SET_COLUMNS_RE = re.compile(
    rf"\(\s*((?:{_FK_SET_COLUMN})(?:\s*,\s*(?:{_FK_SET_COLUMN}))*)\s*\)\s*"
)


class ForeignKeyDef(BaseModel):
    """A foreign key constraint (preserved and re-created on DSQL after load)."""

    model_config = ConfigDict(extra="forbid")

    name: str = Field(min_length=1)
    columns: list[str] = Field(min_length=1)
    referenced_table: str = Field(min_length=1)
    referenced_columns: list[str] = Field(min_length=1)
    # The MySQL referential ACTIONS (``CASCADE`` / ``SET NULL`` / ``RESTRICT`` /
    # ``NO ACTION`` / ``SET DEFAULT``), upper-cased, or ``None`` for the default
    # (``NO ACTION``). These matter beyond the dropped constraint itself: MySQL
    # performs a cascade INSIDE the InnoDB engine, so the resulting child-row
    # changes are never written to the binary log (MySQL bug #32506, closed as
    # documented behavior -- the same reason "cascaded foreign key actions do not
    # activate triggers"). Debezium reads the binary log, so a CDC stream CANNOT
    # replicate them; and the tool applies foreign keys only at cut over (never while
    # the sink streams), so there is no target-side FK to re-perform the cascade in
    # flight. The child rows the source cascade removed/nulled are therefore left as
    # orphans on the target: the key is still added at cut over (NOT VALID, it refuses
    # every new orphan), but Aurora DSQL's validation of the loaded rows fails on them,
    # and Cut over holds Finish on such a key until it validates (G142) -- an actionable
    # per-key report, not silent divergence. The assessor uses these to flag the
    # affected tables up front. A PostgreSQL 15+ ON DELETE SET NULL / SET DEFAULT keeps its
    # column list as reflected (``SET NULL (b)``; see ``on_delete_set_columns``).
    on_delete: Optional[str] = None
    on_update: Optional[str] = None
    # PostgreSQL only (G152): a MySQL foreign key is never deferrable, InnoDB ignores MATCH
    # and MySQL has no NOT ENFORCED, so a MySQL key keeps every default. Each is left out of
    # the payload while it has its default (this model is extra="forbid"), so an inventory
    # or saved session without such a key still loads on an older build, and one from an
    # older build loads here. One with such a key does not load on v0.1.574 or earlier
    # (see SourceInventory.server_settings).
    deferrable: bool = Field(
        default=False,
        exclude_if=lambda v: not v,
        description=(
            "True for a PostgreSQL foreign key declared DEFERRABLE (SQLAlchemy's reflected "
            "``deferrable`` option): re-created DEFERRABLE on Aurora DSQL, which accepts it."
        ),
    )
    initially_deferred: bool = Field(
        default=False,
        exclude_if=lambda v: not v,
        description=(
            "True for one declared INITIALLY DEFERRED (the reflected ``initially`` option): "
            "checked at commit instead of after each statement. Implies DEFERRABLE, as in "
            "PostgreSQL."
        ),
    )
    match_full: bool = Field(
        default=False,
        exclude_if=lambda v: not v,
        description=(
            "True for MATCH FULL (the reflected ``match`` option): a row whose key columns "
            "are all NULL is exempt, one with some of them NULL is refused. False is "
            "PostgreSQL's default MATCH SIMPLE, under which a NULL in any key column "
            "exempts the row."
        ),
    )
    enforced: bool = Field(
        default=True,
        exclude_if=lambda v: v,
        description=(
            "False for a PostgreSQL 18 foreign key declared NOT ENFORCED "
            "(``pg_constraint.conenforced``): the source never checks it. Not created on "
            "Aurora DSQL, which has no NOT ENFORCED and would enforce it."
        ),
    )
    period: bool = Field(
        default=False,
        exclude_if=lambda v: not v,
        description=(
            "True for a PostgreSQL 18 FOREIGN KEY (..., PERIOD p) REFERENCES t (..., PERIOD "
            "v) (``pg_constraint.conperiod``; G163): each child's period must be covered by "
            "parent periods of the same key. ``columns`` / ``referenced_columns`` end with "
            "the period columns. Not created on Aurora DSQL, which has no PERIOD: a plain key "
            "on the same columns would demand an equal period instead."
        ),
    )

    @property
    def created_on_target(self) -> bool:
        """True for a key Schema Conversion re-creates on Aurora DSQL: every one but a
        PostgreSQL 18 NOT ENFORCED key (G152) and a PERIOD key (G163)."""
        return self.enforced and not self.period

    @property
    def is_deferrable(self) -> bool:
        """True when the key is DEFERRABLE (INITIALLY DEFERRED implies it, as in PostgreSQL)."""
        return self.deferrable or self.initially_deferred

    @property
    def on_delete_set_columns(self) -> "list[str]":
        """The columns a PostgreSQL 15+ ``ON DELETE SET NULL (a, b)`` / ``SET DEFAULT (a)``
        lists, as PostgreSQL stores them (G193): a deleted parent row sets only these and
        leaves the key's other columns as they are, where a plain SET NULL / SET DEFAULT
        sets every key column. Empty for any other action and for a list that cannot be
        read -- and for every MySQL key, whose actions never have one. PostgreSQL takes a
        column list on ON DELETE only, never on ON UPDATE."""
        words, paren, listed = (self.on_delete or "").partition("(")
        action = " ".join(words.upper().replace("_", " ").split())
        match = _FK_SET_COLUMNS_RE.fullmatch(paren + listed) if paren else None
        if match is None or action not in ("SET NULL", "SET DEFAULT"):
            return []
        return [
            token[1:-1].replace('""', '"') if token.startswith('"')
            else pg_fold_unquoted(token)
            for token in re.findall(_FK_SET_COLUMN, match.group(1))
        ]

    @property
    def has_cascade_action(self) -> bool:
        """True when this FK cascades (or nulls/defaults) child rows automatically.

        Any action MySQL performs on the child table by itself is invisible to the
        binary log, so all of them are un-replicable by CDC -- not just ``CASCADE``.
        ``RESTRICT``/``NO ACTION`` only REJECT the parent change, so they never
        produce an unlogged child write and are excluded.
        """
        actions = {
            (self.on_delete or "").upper().replace("_", " "),
            (self.on_update or "").upper().replace("_", " "),
        }
        return bool(actions & {"CASCADE", "SET NULL", "SET DEFAULT"})


class CheckConstraintDef(BaseModel):
    """A MySQL ``CHECK`` constraint reflected from the source table.

    The converter does not re-emit arbitrary CHECK expressions (a MySQL expression can
    use functions/operators that differ in PostgreSQL/DSQL, so a blind copy risks
    invalid DDL); this exists so a source-enforced CHECK is at least SURFACED (assessor
    flags the table MANUAL) rather than silently dropped -- a Property 8 completeness
    requirement.
    """

    model_config = ConfigDict(extra="forbid")

    name: str = Field(min_length=1)
    # The constraint's SQL text as reflected (``sqltext``), e.g. ``price > 0``. Kept for
    # display so the operator can re-create the check on the target by hand if needed.
    expression: str = ""
    # True for a PostgreSQL ``NOT VALID`` CHECK. Such a constraint is enforced on NEW writes
    # but was never checked against the rows ALREADY stored, so it does not prove anything
    # about existing data -- a column it appears to limit can still hold a multi-megabyte
    # value written before the constraint was added. Captured so a size analysis cannot treat
    # it as a bound. Reflected from SQLAlchemy's ``dialect_options``; False for MySQL.
    not_valid: bool = False


class ExclusionConstraintDef(BaseModel):
    """A PostgreSQL ``EXCLUDE`` constraint (``pg_constraint.contype = 'x'``).

    Aurora DSQL rejects EXCLUDE constraints (in ``CREATE TABLE`` and in ``ALTER TABLE ...
    ADD CONSTRAINT``, live-verified), so the rule is not enforced on the target after cut
    over. SQLAlchemy reflects the index that enforces it as an ordinary, non-unique index;
    introspection moves it here instead, because that index existed only to enforce the
    rule: Schema Conversion does not create it, and it counts toward nothing (the index
    budget, the index renames).
    """

    model_config = ConfigDict(extra="forbid")

    name: str = Field(min_length=1)
    # ``pg_get_constraintdef`` text, e.g. ``EXCLUDE USING gist (room WITH =, during WITH
    # &&)``: what the operator has to enforce in the application. Schema DDL, never row data.
    definition: str = ""
    # The name of the index that enforced it on the source (usually the constraint's own).
    index: Optional[str] = None


class TemporalKeyDef(BaseModel):
    """A PostgreSQL 18 ``PRIMARY KEY`` / ``UNIQUE`` key declared ``WITHOUT OVERLAPS``.

    PostgreSQL enforces it like an exclusion constraint (``=`` on the other columns, ``&&``
    on the period column). Aurora DSQL has no WITHOUT OVERLAPS, so the key is created as an
    ordinary key on the same columns: it refuses only an exact duplicate, and rows of one
    key whose periods overlap are accepted after cut over. Read from
    ``pg_constraint.conperiod``, a column PostgreSQL 13-17 do not have.
    """

    model_config = ConfigDict(extra="forbid")

    name: str = Field(min_length=1)
    # ``pg_get_constraintdef`` text, e.g. ``PRIMARY KEY (id, valid_at WITHOUT OVERLAPS)``.
    definition: str = ""
    # True for the table's PRIMARY KEY, False for a UNIQUE constraint.
    primary: bool = False
    # The name of the index that enforced it on the source (the UNIQUE one's is the
    # secondary index Schema Conversion creates as an ordinary UNIQUE index).
    index: Optional[str] = None


class DeferrableKeyDef(BaseModel):
    """A PostgreSQL ``PRIMARY KEY`` / ``UNIQUE`` constraint declared ``DEFERRABLE`` (G152).

    PostgreSQL checks such a key at the end of each statement (``INITIALLY IMMEDIATE``) or
    at commit (``INITIALLY DEFERRED``), so a transaction can hold two rows with one key
    value until then -- swapping two rows' values, renumbering. Aurora DSQL rejects
    DEFERRABLE on a unique key (live-verified: unique keys are indexes there), so the key is
    created as an ordinary one, which the target checks immediately. Read from
    ``pg_constraint.condeferrable``: SQLAlchemy reflects a key's columns, not this.
    """

    model_config = ConfigDict(extra="forbid")

    name: str = Field(min_length=1)
    # ``pg_get_constraintdef`` text, e.g. ``UNIQUE (code) DEFERRABLE INITIALLY DEFERRED``.
    definition: str = ""
    # True for the table's PRIMARY KEY, False for a UNIQUE constraint.
    primary: bool = False
    # True when the source checks it at commit (``condeferred``), not after each statement.
    initially_deferred: bool = False
    # The name of the index that enforces it on the source (the UNIQUE one's is the
    # secondary index Schema Conversion creates as an ordinary UNIQUE index).
    index: Optional[str] = None


class TableDef(BaseModel):
    """A source table definition."""

    model_config = ConfigDict(extra="forbid")

    name: str = Field(min_length=1)
    columns: list[ColumnDef] = Field(default_factory=list)
    primary_key: list[str] = Field(default_factory=list)
    indexes: list[IndexDef] = Field(default_factory=list)
    foreign_keys: list[ForeignKeyDef] = Field(default_factory=list)
    check_constraints: list[CheckConstraintDef] = Field(default_factory=list)
    auto_increment_column: Optional[str] = None
    partitioned: bool = Field(
        default=False,
        description="True when the source table uses MySQL native partitioning.",
    )
    expression_indexes: list[str] = Field(
        default_factory=list,
        description=(
            "Names of MySQL functional/expression indexes (e.g. KEY ((LOWER(email)))). "
            "Reflection captures only plain column key-parts, so an all-expression index "
            "is dropped; recorded here so the conversion can warn it was not carried over."
        ),
    )
    comment: Optional[str] = Field(
        default=None,
        description="MySQL table COMMENT, if any. Not carried to Aurora DSQL (dropped).",
    )
    # PostgreSQL rules Aurora DSQL cannot enforce (G151). Left out of the payload while
    # empty, like SourceInventory.server_settings: this model is extra="forbid", so an
    # inventory or saved session that never read them still loads on an older build. One
    # that holds any does not load on v0.1.574 or earlier (see server_settings there).
    exclusion_constraints: list[ExclusionConstraintDef] = Field(
        default_factory=list,
        exclude_if=lambda v: not v,
        description=(
            "PostgreSQL EXCLUDE constraints. Not created on Aurora DSQL, which rejects "
            "them, and their indexes are not in ``indexes``."
        ),
    )
    temporal_keys: list[TemporalKeyDef] = Field(
        default_factory=list,
        exclude_if=lambda v: not v,
        description=(
            "PostgreSQL 18 PRIMARY KEY / UNIQUE keys declared WITHOUT OVERLAPS. Created "
            "as ordinary keys on the same columns, without the no-overlap rule."
        ),
    )
    # G152, left out of the payload while empty like the two above.
    deferrable_keys: list[DeferrableKeyDef] = Field(
        default_factory=list,
        exclude_if=lambda v: not v,
        description=(
            "PostgreSQL PRIMARY KEY / UNIQUE constraints declared DEFERRABLE. Created as "
            "ordinary keys, which Aurora DSQL checks immediately."
        ),
    )


def apply_lob_exclusions(
    table: "TableDef", excluded: "Optional[Iterable[str]]"
) -> "TableDef":
    """Return ``table`` with the user-excluded LOB columns dropped from its columns.

    This is the single rule for the migration-wide oversized-LOB exclusion. Both
    the Full Load engine (whose exporter SELECT list and importer INSERT list derive
    from ``table.columns``) and the loadability prerequisite (which compares the
    target's value-required columns against the source columns) filter the table
    through this function, so the pre-load gate judges exactly the column set the
    load will write -- an excluded ``NOT NULL``/no-default target column correctly
    flips the gate to FAIL instead of passing and then failing every batch.

    A PRIMARY-KEY column is never dropped, even if listed in ``excluded`` (the
    candidate list already excludes PKs): the PK anchors keyset streaming and the
    ON CONFLICT key. Returns ``table`` unchanged when there is nothing to exclude
    (the common case -- no copy).
    """
    if not excluded:
        return table
    pk = set(table.primary_key)
    drop = {name for name in excluded if name not in pk}
    if not drop:
        return table
    kept = [column for column in table.columns if column.name not in drop]
    return table.model_copy(update={"columns": kept})


class ViewDef(BaseModel):
    """A source view definition.

    Also carries the two PostgreSQL relation kinds that are NOT plain views yet have
    NO Aurora DSQL target -- a materialized view and a foreign table -- via
    :attr:`unsupported_kind`. Neither is returned by ``get_view_names`` /
    ``get_table_names`` (relkinds 'm'/'f'), so without capturing them here they would be
    silently absent from the migration. They are represented as views (they must not
    enter Full Load) but flagged so Evaluation surfaces them UNSUPPORTED and Schema
    Conversion does not downgrade a materialized view to a plain view (Property 6).
    """

    model_config = ConfigDict(extra="forbid")

    name: str = Field(min_length=1)
    definition: str = ""
    unsupported_kind: Optional[str] = Field(
        default=None,
        description=(
            "Set when this relation is a PostgreSQL kind Aurora DSQL cannot host: the "
            "human label ``materialized view`` or ``foreign table``. None for an "
            "ordinary view. Drives the UNSUPPORTED Evaluation finding and keeps Schema "
            "Conversion from silently converting it to a plain view."
        ),
    )
    # Left out of the payload while empty, like TableDef.exclusion_constraints: this model is
    # extra="forbid", so an inventory or saved session that never read them still loads on
    # an older build (one that holds any is restored there without them, logged by name).
    options: tuple[str, ...] = Field(
        default=(),
        exclude_if=lambda v: not v,
        description=(
            "A PostgreSQL view's options, as ``name=value`` (``check_option=cascaded``, "
            "``security_invoker=true``, ``security_barrier=true``), from "
            "``pg_class.reloptions``: pg_get_viewdef returns only the query. Written in the "
            "target CREATE VIEW's ``WITH (...)``. Empty for a MySQL view, whose check "
            "option and SQL SECURITY are in its definition."
        ),
    )


class ObjectType(str, Enum):
    """Kinds of non-table/view source objects tracked in the inventory."""

    TRIGGER = "TRIGGER"
    ROUTINE = "ROUTINE"
    PROCEDURE = "PROCEDURE"
    FUNCTION = "FUNCTION"
    EVENT = "EVENT"


class ObjectRef(BaseModel):
    """A lightweight reference to a source object (trigger or routine)."""

    model_config = ConfigDict(extra="forbid")

    name: str = Field(min_length=1)
    object_type: ObjectType
    unsupported_kind: Optional[str] = Field(
        default=None,
        # Left out of the payload at its default, so a v0.1.591 build (extra="forbid") still
        # loads every trigger, routine and event this version saved but such a routine or
        # trigger.
        exclude_if=lambda v: v is None,
        description=(
            "Set on a PostgreSQL object Aurora DSQL cannot host as it is, as a human label. "
            "A routine: ``aggregate`` (pg_proc.prokind 'a') or ``window function`` ('w'), "
            "both reported as a FUNCTION, or ``LANGUAGE <lanname> function`` / ``LANGUAGE "
            "<lanname> procedure`` for one written in a language other than SQL or "
            "PL/pgSQL. A trigger: ``TRUNCATE trigger`` for one that fires on TRUNCATE "
            "(alone or with other events). None for every other object. Keeps a routine's "
            "findings UNSUPPORTED instead of advising to re-create it from "
            "pg_get_functiondef() (which refuses an aggregate), and gives a TRUNCATE "
            "trigger the advice to put its logic in a statement-level DELETE trigger."
        ),
    )
    source_state: Optional[str] = Field(
        default=None,
        # Left out of the payload at its default, for the same reason as above.
        exclude_if=lambda v: v is None,
        description=(
            "Set on a PostgreSQL trigger the application's writes do not fire on the "
            "source: ``disabled`` (DISABLE TRIGGER) or ``replica only`` (ENABLE REPLICA "
            "TRIGGER). None for every other object, a trigger that fires included."
        ),
    )


class SourceInventory(BaseModel):
    """The full set of source objects collected by introspection."""

    model_config = ConfigDict(extra="forbid")

    tables: list[TableDef] = Field(default_factory=list)
    views: list[ViewDef] = Field(default_factory=list)
    triggers: list[ObjectRef] = Field(default_factory=list)
    routines: list[ObjectRef] = Field(default_factory=list)
    events: list[ObjectRef] = Field(
        default_factory=list,
        description="MySQL scheduled EVENTs (no Aurora DSQL equivalent).",
    )
    # Installed PostgreSQL EXTENSIONs, as "name (schema)". Their own objects are
    # deliberately NOT in the lists above -- an extension's functions/tables/matviews are
    # not the user's to re-create, and listing them buried the real findings (one
    # pgcrypto install added 36 UNSUPPORTED rows). The extension itself IS reported,
    # because Aurora DSQL provides no extensions, so application SQL that calls one has a
    # real incompatibility: the signal is kept, in one line per extension instead of N per
    # object. Empty for MySQL and for a PostgreSQL source with no extensions.
    extensions: list[str] = Field(default_factory=list)
    # The SOURCE database's default collation (PostgreSQL ``datcollate``), when readable.
    # Database-scoped like ``extensions``. Aurora DSQL runs ``C``, so any other value means
    # every text column that inherits the default sorts and compares differently on the
    # target -- a change no per-column capture can see, because such a column's collation is
    # literally named ``default``. None for MySQL and when it could not be read.
    database_collation: Optional[str] = None
    # Other databases on the same server (PostgreSQL only; empty for MySQL, which
    # assesses the whole cluster). Read so a run that found ZERO migratable tables can
    # name the likely cause -- the wrong database -- instead of reporting a clean,
    # confident evaluation of nothing. Aurora always provides an empty ``postgres``
    # database next to the real one, which is exactly what gets connected by mistake.
    sibling_databases: list[str] = Field(default_factory=list)
    # The source server's settings an application session gets by default, read once per
    # introspection (G148): MySQL's GLOBAL values -- the tool's own sessions pin time_zone
    # and sql_mode, so their session values say nothing about the application's -- and
    # PostgreSQL's default TimeZone with its ALTER DATABASE / ALTER ROLE overrides. Values
    # only, never a credential. Left OUT of the payload while empty, like the job state's
    # optional fields: this model is extra="forbid", so an inventory or saved session that
    # never read them still loads on an older build, and one from an older build loads here.
    # One that holds any (a MySQL inventory Evaluation read does) does not: v0.1.574 and
    # earlier ignore such a saved session and start it fresh, and their next save
    # overwrites it. Later builds restore it without the fields they do not know
    # (session_state_store._snapshot_from_payload).
    server_settings: dict[str, str] = Field(
        default_factory=dict, exclude_if=lambda v: not v
    )


# ---------------------------------------------------------------------------
# Target catalog inventory (Aurora DSQL / PostgreSQL)
# ---------------------------------------------------------------------------


class TargetObjectKind(str, Enum):
    """Kind of a browsable relation discovered on the target catalog."""

    TABLE = "TABLE"
    VIEW = "VIEW"


class TargetColumnDef(BaseModel):
    """A single column of a target relation (read from the catalog)."""

    model_config = ConfigDict(extra="forbid")

    name: str = Field(min_length=1)
    data_type: str = Field(min_length=1, description="PostgreSQL/DSQL data type.")
    nullable: bool = True


class TargetIndexDef(BaseModel):
    """An index that already exists on a target relation."""

    model_config = ConfigDict(extra="forbid")

    name: str = Field(min_length=1)
    unique: bool = False


class TargetRelation(BaseModel):
    """A table or view discovered on the target, with its columns and indexes.

    ``kind`` distinguishes tables from views so that existence/conflict reports
    can name the object kind, while ``schema_name``/``name`` together identify
    the object for pre-apply conflict detection (Requirement 10.3).
    """

    model_config = ConfigDict(extra="forbid")

    schema_name: str = Field(min_length=1)
    name: str = Field(min_length=1)
    kind: TargetObjectKind
    columns: list[TargetColumnDef] = Field(default_factory=list)
    indexes: list[TargetIndexDef] = Field(default_factory=list)

    @property
    def qualified_name(self) -> str:
        """Return the ``schema.name`` identifier for this relation."""
        return f"{self.schema_name}.{self.name}"


class TargetSchemaNode(BaseModel):
    """A schema node in the target object tree, grouping its relations."""

    model_config = ConfigDict(extra="forbid")

    name: str = Field(min_length=1)
    tables: list[TargetRelation] = Field(default_factory=list)
    views: list[TargetRelation] = Field(default_factory=list)


class TargetInventory(BaseModel):
    """The object tree browsed from the target DSQL catalog (Requirement 10.1).

    Schemas contain tables and views, each of which carries its columns and
    indexes. The tree is used to render the browsable object view and to detect
    whether an object already exists before applying converted DDL
    (Requirement 10.3).
    """

    model_config = ConfigDict(extra="forbid")

    schemas: list[TargetSchemaNode] = Field(default_factory=list)


# ---------------------------------------------------------------------------
# Schema apply (DDL executor)
# ---------------------------------------------------------------------------


class ApplyMode(str, Enum):
    """How to handle a target object that already exists when applying DDL.

    - ``SKIP_IF_EXISTS``: leave the existing object untouched and report it as
      skipped (non-destructive, the safe default).
    - ``REPLACE``: drop the existing object and recreate it. This is destructive
      and therefore requires an explicit confirmation before it is performed
      (Requirement 10.6 / Property 12).
    """

    SKIP_IF_EXISTS = "SKIP_IF_EXISTS"
    REPLACE = "REPLACE"


class ApplyStatus(str, Enum):
    """Per-object outcome of applying converted DDL to the target (Req 10.7)."""

    CREATED = "CREATED"
    SKIPPED = "SKIPPED"
    FAILED = "FAILED"


class DdlPreview(BaseModel):
    """A side-by-side preview of an object's source vs. converted target DDL.

    Powers the SCT-like diff view (Requirement 10.2): it pairs the current source
    DDL with the converted target DDL and reports whether the object already
    exists on the target, so an existence/conflict can be surfaced before apply
    (Requirement 10.3). ``object_name`` is derived from the target DDL.
    """

    model_config = ConfigDict(extra="forbid")

    object_name: str = Field(min_length=1)
    source_ddl: str = ""
    target_ddl: str = Field(min_length=1)
    exists: bool = False


class ApplyResult(BaseModel):
    """The per-object result of applying one converted DDL statement (Req 10.7).

    ``status`` is ``CREATED`` when the object was created (or replaced),
    ``SKIPPED`` when it already existed under :attr:`ApplyMode.SKIP_IF_EXISTS`,
    and ``FAILED`` when the apply could not be performed (e.g. a destructive
    ``REPLACE`` was not confirmed, or the target rejected the DDL). ``detail`` is
    a human-readable, log-safe explanation of the outcome or the failure reason.
    """

    model_config = ConfigDict(extra="forbid")

    object_name: str = Field(min_length=1)
    status: ApplyStatus
    detail: str = ""
    # Something the user has to know beyond the status, shown instead of the generic
    # result text (e.g. a view skipped because an earlier version created it under its
    # lower-case name). Empty for an ordinary outcome.
    note: str = ""
    # FAILED because Aurora DSQL refused the DROP: the object is still there, with its rows.
    drop_refused: bool = False


# ---------------------------------------------------------------------------
# Compatibility assessment
# ---------------------------------------------------------------------------


class ConversionNoteKind(str, Enum):
    """Whether a finding is a real gap or just advice. Shared by BOTH assessments.

    ``Classification`` answers "how much work" (MANUAL vs UNSUPPORTED) but not "is
    anything actually wrong". Those are different questions, and conflating them made
    advice look like a defect: a kept AUTO_INCREMENT key converts perfectly and works --
    switching to a UUID/random or cached-identity key is a *throughput* recommendation
    for DSQL's partitioning, not a problem to fix. Presenting it with the same amber
    "warning" treatment as a removed foreign key (which genuinely dropped a constraint
    from the DDL) overstated it.

    * ``LOSS`` -- the conversion could not carry something over, or changed
      semantics: a removed foreign key, a dropped collation, an unmapped type, a
      table that needs a primary key. Something is missing or different, and the
      operator has to decide what to do about it.
    * ``RECOMMENDATION`` -- the conversion is complete and correct; this is advice
      about running well on DSQL. Ignoring it costs performance, not correctness.

    This lives here, not in ``core.converter``, because Schema Conversion and Evaluation
    both need it. It was converter-local when introduced (v0.1.151), so only Schema
    Conversion got the distinction and Evaluation kept calling an AUTO_INCREMENT key a
    risk -- the two screens contradicted each other about the same key for 20 releases.
    One shared enum makes that class of drift impossible rather than merely fixed once.
    """

    LOSS = "LOSS"
    RECOMMENDATION = "RECOMMENDATION"


class Classification(str, Enum):
    """Migration classification for a source object."""

    AUTO = "AUTO"
    MANUAL = "MANUAL"
    UNSUPPORTED = "UNSUPPORTED"


class EffortLevel(str, Enum):
    """Estimated manual effort to convert a non-automatic object (SCT-style).

    Mirrors AWS Schema Conversion Tool's assessment effort buckets so the report
    conveys how much manual work a conversion that cannot be done automatically
    will take (see the SCT "Assessment report summary"):

    - ``SIMPLE``: can be completed in less than two hours.
    - ``MEDIUM``: more complex, two to six hours.
    - ``SIGNIFICANT``: very complex, more than six hours.

    ``AUTO`` items have no effort (``None``); only ``MANUAL``/``UNSUPPORTED``
    items carry an effort estimate.
    """

    SIMPLE = "SIMPLE"
    MEDIUM = "MEDIUM"
    SIGNIFICANT = "SIGNIFICANT"


class AssessmentItem(BaseModel):
    """One assessed object with its classification, effort, and guidance."""

    model_config = ConfigDict(extra="forbid")

    object_name: str = Field(min_length=1)
    rule_id: str = Field(min_length=1)
    classification: Classification
    risk: str = ""
    recommendation: str = ""
    effort: Optional[EffortLevel] = Field(
        default=None,
        description=(
            "Estimated manual conversion effort for a non-automatic item; "
            "None for AUTO (no manual work)."
        ),
    )
    kind: str = Field(
        default="OBJECT",
        min_length=1,
        description="Object kind (e.g. TABLE/VIEW/TRIGGER/ROUTINE) for grouping.",
    )
    concerns: list["AssessmentConcern"] = Field(
        default_factory=list,
        description=(
            "The individual findings behind this item, one per matched rule, most "
            "severe first. ``risk``/``recommendation`` remain the semicolon-joined "
            "summary of these for back-compat and for flat exports; anything that "
            "presents the item to a human should render THESE instead, because a "
            "table matching five rules produced one unreadable run-on sentence."
        ),
    )


class AssessmentConcern(BaseModel):
    """One finding about an object: what the risk is and what to do about it.

    An object commonly matches several independent rules -- a foreign key, an
    AUTO_INCREMENT key, a CI collation, an ENUM column and an ON UPDATE timestamp are
    five separate decisions with five separate fixes. Collapsing them into a single
    ``"a; b; c; d; e"`` string made the report unreadable exactly when it had the most to
    say, and pairing each risk with its own recommendation was left to the reader.
    """

    model_config = ConfigDict(extra="forbid")

    rule_id: str = Field(min_length=1)
    classification: Classification
    risk: str = ""
    recommendation: str = ""
    effort: Optional[EffortLevel] = None
    note_kind: ConversionNoteKind = Field(
        default=ConversionNoteKind.LOSS,
        description=(
            "Whether this finding reports a real gap (LOSS -- the default, and what "
            "every finding historically meant) or advice on an otherwise-correct "
            "conversion (RECOMMENDATION). Named ``note_kind`` because ``kind`` on the "
            "owning AssessmentItem already means the OBJECT kind (TABLE/VIEW/...)."
        ),
    )

    @property
    def is_advisory(self) -> bool:
        """True when ignoring this finding costs performance, not correctness."""
        return self.note_kind is ConversionNoteKind.RECOMMENDATION


# Items that record how a report was made rather than an object to migrate -- the
# PostgreSQL catalog probe's "checked" note, which lets a refresh or a restore tell a
# report whose probe found nothing from one made before the probe existed. Kept in the
# report (and its exports' data), never counted, listed or scored.
REPORT_MARKER_RULE_IDS = frozenset({"PG_CATALOG_CHECKED"})


class AssessmentReport(BaseModel):
    """Result of the compatibility assessment over a source inventory."""

    model_config = ConfigDict(extra="forbid")

    items: list[AssessmentItem] = Field(default_factory=list)
    summary: dict[Classification, int] = Field(default_factory=dict)
    effort_summary: dict[EffortLevel, int] = Field(default_factory=dict)

    @property
    def assessed_items(self) -> list[AssessmentItem]:
        """The items that are objects to migrate: every item but the report's own markers
        (:data:`REPORT_MARKER_RULE_IDS`), which every count, list and score leaves out."""
        return [item for item in self.items if item.rule_id not in REPORT_MARKER_RULE_IDS]

    @classmethod
    def from_items(cls, items: list[AssessmentItem]) -> "AssessmentReport":
        """Build a report and compute per-classification and per-effort summaries.

        Every :class:`Classification` and :class:`EffortLevel` is present in the
        respective summary (0 when absent), so consumers never need to guard
        against missing keys. The effort summary counts only items that carry an
        effort estimate (the non-automatic ones).
        """
        summary = {classification: 0 for classification in Classification}
        effort_summary = {level: 0 for level in EffortLevel}
        for item in items:
            if item.rule_id in REPORT_MARKER_RULE_IDS:
                continue
            summary[item.classification] += 1
            if item.effort is not None:
                effort_summary[item.effort] += 1
        return cls(items=list(items), summary=summary, effort_summary=effort_summary)


# ---------------------------------------------------------------------------
# Data migration job state
# ---------------------------------------------------------------------------


class ChunkState(BaseModel):
    """Runtime state of a single chunk, persisted for resumability."""

    model_config = ConfigDict(extra="forbid")

    chunk_id: str = Field(min_length=1)
    status: Literal["PENDING", "IN_PROGRESS", "DONE", "FAILED"] = "PENDING"
    rows_loaded: int = Field(default=0, ge=0)
    # Rows that already existed on the target and were skipped by the idempotent
    # ``INSERT ... ON CONFLICT DO NOTHING`` load (not newly inserted). Counting
    # these separately lets the completeness check treat a table as complete when
    # every source row is either newly loaded OR already present, instead of
    # falsely flagging a "row-count mismatch" for a table whose rows pre-existed.
    rows_skipped: int = Field(default=0, ge=0)
    # Rows PERMANENTLY DROPPED from this table's load -- a non-retryable per-row
    # error such as a value over DSQL's ~1 MiB per-value limit. Unlike
    # ``rows_skipped`` (already present on the target) these rows are NOT on the
    # target and never will be without fixing the source, so they are a real data
    # gap. Tracked here because the completeness verdict was structurally blind to
    # them: it compared loaded-vs-estimate only, and the estimate's sampling
    # tolerance silently absorbed the shortfall, so a run that dropped rows still
    # reported "All N tables loaded every source row".
    rows_quarantined: int = Field(default=0, ge=0)
    attempts: int = Field(default=0, ge=0)
    # Wall-clock timing for per-table ETA (while running) and total elapsed (when
    # finished). Set when the chunk starts and reaches a terminal state.
    started_at: Optional[datetime] = None
    finished_at: Optional[datetime] = None
    # G137: how many primary-key ranges a load read this table in (Reader shards per large
    # table) since the table was last recreated; None when one reader read it. A MySQL table
    # read in parts holds rows from several snapshots, so its copy is consistent only once
    # CDC replays it from the start point taken before the load. Set from a load's plan when
    # its parts write rows, kept by every later load that does not recreate the table (an
    # append, a one-unit load, a failed or stopped one) and cleared by one that does, or by a
    # Validation whose CHECKSUM comparison matched the table after its last load (the copy
    # then equals the source). Left OUT of the payload while None, so a job snapshot still
    # loads on an older build (extra="forbid").
    reader_shards: Optional[int] = Field(
        default=None, ge=1, exclude_if=lambda v: not v
    )
    # P4a: set when a DONE table's secondary indexes have not been submitted yet. A load that
    # recreated the table leaves its CREATE INDEX ASYNC statements to the run's index pass,
    # which submits them only after every table's data has loaded and clears this table by
    # table; a run that ends first (a Stop during that pass, an app restart, Aurora DSQL not
    # answering) keeps it, and so does a retry, which submits them without reloading the
    # data. Left OUT of the payload while False, so a job snapshot still loads on an older
    # build (extra="forbid").
    indexes_pending: bool = Field(default=False, exclude_if=lambda v: not v)


class Watermark(BaseModel):
    """A consistency point captured at the start of a data export (Property 11).

    A watermark pins the exact point-in-time a snapshot reflects so that the
    export can be audited, a future CDC catch-up can be resumed, and validation
    can compare source/target as-of this point (Requirements 5.7, 5.8).

    All fields except ``snapshot_timestamp`` and ``table_row_counts`` are
    optional because binlog/GTID metadata may be unavailable (e.g. binary
    logging disabled, or ``SHOW MASTER STATUS`` restricted on RDS/Aurora). The
    capturer records whatever is available and leaves the rest ``None`` while
    still producing a valid watermark.
    """

    model_config = ConfigDict(extra="forbid")

    binlog_file: Optional[str] = Field(
        default=None, description="MySQL binlog file name (e.g. 'mysql-bin.000123')."
    )
    binlog_position: Optional[int] = Field(
        default=None, ge=0, description="Position within the binlog file."
    )
    gtid_executed: Optional[str] = Field(
        default=None,
        description="The '@@GLOBAL.gtid_executed' set at the snapshot point.",
    )
    server_uuid: Optional[str] = Field(
        default=None, description="The source server's '@@GLOBAL.server_uuid'."
    )
    # Left OUT of the payload while empty, like table_fingerprints below: this model is
    # extra="forbid", so a watermark that never recorded it still loads on an older build.
    gtid_mode: Optional[str] = Field(
        default=None,
        exclude_if=lambda v: not v,
        description=(
            "The source's @@GLOBAL.gtid_mode when this point was captured (MySQL). Start "
            "CDC refuses a start point captured while it was not ON once the source is ON. "
            "None when unread, for PostgreSQL, or for a watermark recorded by an earlier "
            "version."
        ),
    )
    # Left OUT of the payload while empty, like gtid_mode above (extra="forbid").
    start_point_fence: Optional[str] = Field(
        default=None,
        exclude_if=lambda v: not v,
        description=(
            "How a MySQL Full load + CDC run made this CDC start point exact before its "
            "Full Load read (G147): 'gtid' (gtid_mode=ON -- the GTID set covers only "
            "committed transactions) or 'flush' (FLUSH BINARY LOGS waited for every "
            "transaction before the point to commit). None when no fence ran: a Full load "
            "only run, a PostgreSQL source, or a watermark from an earlier version -- such a "
            "binlog file:position can cover a transaction that was still committing when it "
            "was read, which neither the load nor CDC then copies."
        ),
    )
    wal_lsn: Optional[str] = Field(
        default=None,
        description=(
            "PostgreSQL WAL LSN (e.g. '3/AF012B8') captured at the snapshot point -- the "
            "PG analog of MySQL's binlog:pos and the coordinate a PostgreSQL CDC catch-up "
            "resumes streaming from for a gapless Full Load -> CDC handoff. None for a "
            "MySQL source, or when it cannot be read (e.g. insufficient privilege). On a "
            "PostgreSQL Full Load + CDC run this is the consistent-point of the logical "
            "replication slot created at capture time (below); otherwise a plain "
            "pg_current_wal_lsn() read."
        ),
    )
    slot_name: Optional[str] = Field(
        default=None,
        description=(
            "Name of the PostgreSQL logical replication slot created on the source at "
            "this consistency point (Full Load + CDC only). The slot pins the source WAL "
            "from wal_lsn until CDC consumes it; the CDC connector resumes from it "
            "(snapshot.mode=never) and teardown drops it. None otherwise."
        ),
    )
    publication_name: Optional[str] = Field(
        default=None,
        description=(
            "Name of the PostgreSQL publication created on the source for the migrated "
            "tables (Full Load + CDC only); the CDC connector captures through it. None "
            "otherwise."
        ),
    )
    snapshot_timestamp: datetime = Field(
        description="UTC timestamp captured at the consistent-snapshot point."
    )
    table_row_counts: dict[str, Optional[int]] = Field(
        default_factory=dict,
        description=(
            "Per-table row counts captured at the snapshot point. A value is ``None`` "
            "when the count is UNKNOWN, which is distinct from a real 0: PostgreSQL 14+ "
            "reports reltuples = -1 for a never-analyzed table (the normal state of a "
            "freshly bulk-loaded source), and the dialect deliberately maps that to None. "
            "Collapsing it to 0 made the panel read \"5 / 0\" -- a target ahead of its "
            "source, which looks like a bug in the migration rather than a missing "
            "estimate. Consumers must render None as \"unknown\", not as a number. "
            "The MySQL start point is the exception: it records an unknown estimate as 0 "
            "on purpose (core.watermark._approximate_row_counts, DP-2), because a None "
            "there would change the Full Load's table start order, the index pass's order "
            "and its completeness verdict."
        ),
    )
    row_counts_approximate: bool = Field(
        default=False,
        description=(
            "True when table_row_counts are approximate estimates read from "
            "information_schema (no COUNT(*) table scan, to minimize source "
            "load). Consumers that need exact counts (e.g. validation) must "
            "re-count rather than trust these as exact."
        ),
    )
    # Left OUT of the payload while empty (a PostgreSQL watermark, a failed read, a
    # watermark from an earlier version), so it still loads on an older build: this model
    # is extra="forbid". Digest-only and O(tables) -- MigrationJob is saved on every update.
    table_fingerprints: dict[str, str] = Field(
        default_factory=dict,
        exclude_if=lambda v: not v,
        description=(
            "Per-table start-point column fingerprints (MySQL; "
            "<version>:<ncols>:<names>:<definition> digests, read just before the binlog "
            "position) that Start CDC compares with the source before a recovery-mode "
            "start. Empty when they could not be read. Also holds BASELINES for the "
            "migratable tables the run did not load, read in the same snapshot before the "
            "binlog position in a separate statement: inert until such a table is captured "
            "(a guarded Full load + CDC load adds it, cdc_added_tables), when the load "
            "and Start CDC compare it with the source."
        ),
    )
    # G17: tables a GUARDED Full load + CDC load added after this watermark (its guards
    # passed before the table's copy began, and the copy completed with no quarantined row,
    # before CDC ever started for the migration), with the rows that load wrote -- a size
    # signal for the partition plan only, never a snapshot count. CDC captures them from
    # this watermark's start point with the run's tables. Never set by Full load only, and
    # ``table_row_counts`` keys stay the run's ORIGINAL set (Validation's scope gap reads
    # them). Left OUT of the payload while empty, like the fields above (extra="forbid").
    cdc_added_tables: dict[str, int] = Field(
        default_factory=dict,
        exclude_if=lambda v: not v,
        description=(
            "Tables a guarded Full load + CDC load added after this watermark, before CDC "
            "started, with the rows that load wrote (a size signal only). CDC captures them "
            "from this start point with the run's tables; table_row_counts keys stay the "
            "run's original set. Never set by Full load only."
        ),
    )


class IndexBuild(BaseModel):
    """One secondary index the Full Load's index pass submitted (``CREATE [UNIQUE] INDEX
    ASYNC``), while Aurora DSQL still builds it -- or once its build failed (P4b).

    ``index`` is the name the catalog stores; ``job_id`` the build's id the statement
    answered with (``None`` when it answered none), read back from ``sys.jobs`` by that id.
    ``details`` (a failed build only) is Aurora DSQL's reason, first line, with any
    ``Key (...)=(...)`` part removed: value-free (Property 7). A failure with no ``job_id`` is
    an index whose ``CREATE`` itself failed. A failed UNIQUE build is a missing constraint.
    Frozen; fields are left out of the payload while unset.
    """

    model_config = ConfigDict(extra="forbid", frozen=True)

    table: str = Field(min_length=1)
    index: str = Field(min_length=1)
    unique: bool = Field(default=False, exclude_if=lambda v: not v)
    job_id: Optional[str] = Field(default=None, exclude_if=lambda v: not v)
    details: Optional[str] = Field(default=None, exclude_if=lambda v: not v)


class IndexBuilds(BaseModel):
    """Aurora DSQL's asynchronous builds of the secondary indexes a Full Load submitted (P4b).

    The run does not wait for them: its index pass records each submission here, and the
    Data Migration step's background watch reads them back by job id and folds what it
    reads in. A completed build is counted, never kept, so the record is bounded by the
    builds still running or failed (``submitted == completed + failed + len(building)``);
    ``completed_by_table`` splits ``completed`` by table (one count per table), so a table
    the lineage recreates takes its old relation's builds out of the counts.
    ``data_loaded_at``: when every table of the run that submitted them had loaded its data
    (the start of its index pass); ``submitted_at``: when the last one was submitted;
    ``finished_at``: when the watch first saw none building (``None`` while any does);
    ``checked_at``: its last read that answered. Left out of the payload while unset, like
    the lists while empty, so a job snapshot still loads on an older build
    (extra="forbid").
    """

    model_config = ConfigDict(extra="forbid")

    submitted: int = Field(default=0, ge=0)
    completed: int = Field(default=0, ge=0)
    failed: int = Field(default=0, ge=0)
    completed_by_table: dict[str, int] = Field(
        default_factory=dict, exclude_if=lambda v: not v
    )
    data_loaded_at: Optional[datetime] = Field(default=None, exclude_if=lambda v: v is None)
    submitted_at: Optional[datetime] = Field(default=None, exclude_if=lambda v: v is None)
    finished_at: Optional[datetime] = Field(default=None, exclude_if=lambda v: v is None)
    checked_at: Optional[datetime] = Field(default=None, exclude_if=lambda v: v is None)
    building: list[IndexBuild] = Field(default_factory=list, exclude_if=lambda v: not v)
    failures: list[IndexBuild] = Field(default_factory=list, exclude_if=lambda v: not v)


class MigrationJob(BaseModel):
    """Aggregate state of a data migration job."""

    model_config = ConfigDict(extra="forbid")

    job_id: str = Field(min_length=1)
    status: Literal["PENDING", "RUNNING", "DONE", "FAILED", "CANCELLED"] = "PENDING"
    chunks: list[ChunkState] = Field(default_factory=list)
    progress_pct: float = Field(default=0.0, ge=0.0, le=100.0)
    error_count: int = Field(default=0, ge=0)
    # Ephemeral Full Load in-process resume marker: shard key -> highest CONTIGUOUSLY
    # completed batch index for that shard reader. This is the compact, O(shards)
    # replacement for a per-batch ``ChunkState`` list on the *ephemeral* per-table /
    # per-shard resume job the batched loader uses to skip already-committed keyset
    # ranges on a same-process source-drop retry. Because batches stream in keyset
    # order (``batch_chunk_id`` maps index -> a stable PK range), a completed
    # contiguous prefix means every range up to that index is committed, so one int
    # per shard captures the resume point instead of one object per batch (a
    # billion-row table would otherwise retain ~hundreds of thousands). It stays empty
    # on the durable per-TABLE tracked job (which is what is persisted/displayed);
    # additive + defaulted so already-persisted job snapshots still deserialize.
    resume_batch_watermark: dict[str, int] = Field(default_factory=dict)
    # Live UI state (not durable): table name -> number of its Full Load readers
    # currently PAUSED by the source-load governor (a table has K shard readers, each
    # of which may pause independently). The progress caption shows a "paused on source
    # load" hint for tables with a count > 0. Maintained by the progress drain from the
    # workers' throttle transitions; empty by default and additive so persisted
    # snapshots still deserialize (a stale entry on a reloaded terminal job is unread).
    throttled_tables: dict[str, int] = Field(default_factory=dict)
    # Live UI state, never stored: the run's last work updates the identity sequence of each
    # table it loaded -- (the table it is at, how many there are). None before that.
    identity_sync: Optional[tuple[int, int]] = Field(default=None, exclude=True)
    # The loaded tables whose identity sequence the last update could not move past the loaded
    # rows, with the reason (value-free). A later update, of Validation or Cut over too, takes a
    # table out. Left OUT of the payload while empty, as recreated_tables is.
    identity_sync_failed: dict[str, str] = Field(
        default_factory=dict, exclude_if=lambda v: not v
    )
    # Retry lineage for the job-keyed error log: table name -> the job id whose error
    # records are AUTHORITATIVE for that table. A retry runs under a NEW job_id (the job
    # manager enforces id uniqueness), and ``_seed_retry_chunks`` carries non-retried
    # chunks forward -- but their per-row error records stay under the PRIOR job id, so a
    # retry left those tables with a quarantined-row COUNT and no reason text (and, with
    # nothing to key a card on, no recovery action either). This map is what restores
    # them: retried tables point at the new job (a clean slate, which is the behavior a
    # retry must have), every other table keeps pointing at the job that recorded it.
    # Self-contained rather than a parent link, so resolution needs no ancestor lookup and
    # survives job pruning. Empty on a first run -> readers fall back to ``job_id``, i.e.
    # the pre-existing behavior. Additive + defaulted so persisted snapshots deserialize.
    table_error_job_ids: dict[str, str] = Field(default_factory=dict)
    # Tables the tool DROP+recreated in this job lineage (the column-exclusion pre-pass
    # and the parent thread-path recreator): a retry must re-run such a table's overlay
    # before it loads. Additive + defaulted so persisted snapshots deserialize, and left
    # OUT of the payload while empty, so a job that recreated nothing still loads on an
    # older build (this model is extra="forbid").
    recreated_tables: list[str] = Field(default_factory=list, exclude_if=lambda v: not v)
    # P4b: Aurora DSQL's async builds of the secondary indexes this job lineage submitted
    # (IndexBuilds). None until a run's index pass submits one; left OUT of the payload
    # while None, so a job snapshot still loads on an older build (extra="forbid").
    index_builds: Optional[IndexBuilds] = Field(
        default=None, exclude_if=lambda v: v is None
    )
    watermark: Optional[Watermark] = Field(
        default=None,
        description=(
            "Consistency point captured at export start. Persisted as part of "
            "the job record so it survives with the job state (Requirement 5.7)."
        ),
    )


# ---------------------------------------------------------------------------
# Data Migration sub-flow: mode, table selection, prerequisites, error log
# ---------------------------------------------------------------------------


class MigrationMode(str, Enum):
    """Which load mode the Data Migration sub-flow runs for selected tables.

    - ``FULL_LOAD``: one-time snapshot load (watermark -> export -> import).
    - ``CDC``: continuous change streaming after the snapshot (Requirement 12).
    """

    FULL_LOAD = "FULL_LOAD"
    CDC = "CDC"


class TableSelection(BaseModel):
    """A user's table selection for the Data Migration sub-flow (multi-table).

    ``selected_tables`` holds qualified ``database.table`` names. An empty list
    means "select all", inferred at resolve time so the common case needs no
    clicks (Usability-first); see :class:`~dsql_migrator.core.table_selection.TableSelector`.
    """

    model_config = ConfigDict(extra="forbid")

    selected_tables: list[str] = Field(
        default_factory=list,
        description="Qualified 'database.table' names; empty => select all.",
    )


class PrerequisiteStatus(str, Enum):
    """Outcome of a single prerequisite check.

    Only a ``FAIL`` on a required check gates progression (Property 14). The
    others are all non-blocking, in decreasing severity:
    ``WARN`` -- something is off and worth attention; ``INFO`` -- an optional
    recommendation or an expected, no-action-needed state (e.g. GTID is off but
    CDC still works; MSK is not yet provisioned because it is created at deploy
    time); ``SKIP`` -- the check does not apply to the requested mode, or it was
    not evaluated because the source could not be reached
    (:attr:`PrerequisiteResult.not_checked`). ``INFO`` is
    deliberately quieter than ``WARN`` (it is not a problem), so the UI shows it
    with an info tone and does not auto-expand its section.
    """

    PASS = "PASS"
    FAIL = "FAIL"
    WARN = "WARN"
    INFO = "INFO"
    SKIP = "SKIP"


class PrerequisiteCheckId(str, Enum):
    """Identifies each prerequisite check (common + CDC-only)."""

    # Common (Full Load + CDC)
    SOURCE_REACHABLE = "SOURCE_REACHABLE"
    REPLICATION_GRANTS = "REPLICATION_GRANTS"
    SELECT_GRANT_SCOPE = "SELECT_GRANT_SCOPE"
    TABLE_PRIMARY_KEY = "TABLE_PRIMARY_KEY"
    TARGET_DSQL_REACHABLE = "TARGET_DSQL_REACHABLE"
    TARGET_IAM_AUTH = "TARGET_IAM_AUTH"
    TARGET_SCHEMA_READY = "TARGET_SCHEMA_READY"
    TARGET_COLUMNS_LOADABLE = "TARGET_COLUMNS_LOADABLE"
    # Per table, only when it fails: a foreign key whose two columns Aurora DSQL cannot
    # compare. It is added after the load (at cut over for a CDC migration), too late to
    # change a column's type.
    FOREIGN_KEY_TYPES = "FOREIGN_KEY_TYPES"
    # Does a value in a LOB column already EXCEED DSQL's 1 MiB per-value limit? The
    # Evaluation finding tells the operator to "check the largest value in each column",
    # and until this check there was no way to do that anywhere in the tool -- so the one
    # concrete fact behind an oversized-LOB warning (will it actually bite?) was only
    # learned when Full Load quarantined the row. NON-blocking: an oversized value is a
    # deliberate decision (accept the quarantine, or exclude the column), not a stop.
    SOURCE_VALUE_SIZE = "SOURCE_VALUE_SIZE"
    # PostgreSQL, per table with row-level security enabled: does the source user read
    # EVERY row (superuser, BYPASSRLS, or the owner of a table that is not FORCE ROW LEVEL
    # SECURITY)? The tool reads with row_security = off, so one its policies apply to has
    # the Full Load and Validation stop on the table rather than copy a subset -- this says
    # so before the run instead of mid-load. Prerequisite reports are not persisted, so a
    # new member reaches no session snapshot.
    ROW_SECURITY = "ROW_SECURITY"
    # CDC-only
    BINLOG_ROW_FORMAT = "BINLOG_ROW_FORMAT"
    BINLOG_RETENTION = "BINLOG_RETENTION"
    GTID_MODE = "GTID_MODE"
    # MySQL Full load + CDC: can the CDC start point be made exact before the Full Load
    # reads (G147)? gtid_mode=ON, or RELOAD for FLUSH BINARY LOGS -- not on Aurora with
    # enhanced binlog unless gtid_mode=ON. Not persisted (reports are not saved).
    START_POINT_FENCE = "START_POINT_FENCE"
    MSK_AVAILABLE = "MSK_AVAILABLE"
    MSK_CONNECT_AVAILABLE = "MSK_CONNECT_AVAILABLE"
    # CDC-only, PostgreSQL source: logical-replication readiness (pgoutput + a slot).
    WAL_LEVEL_LOGICAL = "WAL_LEVEL_LOGICAL"
    REPLICATION_ROLE = "REPLICATION_ROLE"
    REPLICATION_SLOTS = "REPLICATION_SLOTS"
    SOURCE_IS_WRITER = "SOURCE_IS_WRITER"
    REPLICA_IDENTITY = "REPLICA_IDENTITY"
    # A DIFFERENT question from REPLICA_IDENTITY, with a different remedy: that one asks
    # whether an identity is set at all and accepts DEFAULT; this one asks whether DEFAULT is
    # ENOUGH, which it is not for a table re-keyed to a composite target primary key. Kept
    # separate so the remediation can say "DEFAULT is not enough -- FULL".
    REPLICA_IDENTITY_COVERS_KEY = "REPLICA_IDENTITY_COVERS_KEY"
    # The PostgreSQL analog of BINLOG_RETENTION: whether the source may discard the WAL
    # the Full-Load-time slot still needs, which would leave the same silent data gap at
    # the Full Load -> CDC handoff.
    SLOT_WAL_RETENTION = "SLOT_WAL_RETENTION"
    # Whether the source user can CREATE the publication CDC needs. Distinct from
    # REPLICATION_ROLE (which is about the SLOT): PostgreSQL additionally requires CREATE
    # on the database plus ownership of every published table, so a correctly-granted
    # least-privilege replication user can still fail at the first step of a CDC start.
    PUBLICATION_PRIVILEGE = "PUBLICATION_PRIVILEGE"
    # Per-table: can this relation be in a publication at all? An UNLOGGED table is
    # rejected by PostgreSQL (its changes are never WAL-logged, so it can never be
    # replicated), which aborts the whole CREATE PUBLICATION.
    TABLE_REPLICABLE = "TABLE_REPLICABLE"
    # Per-table, one level DOWN from TABLE_REPLICABLE: the table publishes fine, but a
    # COLUMN's PostgreSQL type cannot survive the change-event hop -- either the sink
    # cannot render it (so the whole row dead-letters) or Debezium drops/alters it (so the
    # column arrives NULL or differently typed, which only a CHECKSUM can see). Full Load
    # carries every one of these correctly, so the divergence exists ONLY on rows that
    # arrive via CDC -- which is why it needs its own pre-deploy row instead of being
    # discovered as a Validation mismatch after the billable MSK infrastructure exists.
    COLUMN_REPLICABLE = "COLUMN_REPLICABLE"
    # Do CDC's publication and replication slot actually EXIST on the source? Distinct
    # from PUBLICATION_PRIVILEGE, which asks whether the user COULD create one: different
    # question, different remedy (grant vs. run the load / re-snapshot). Keeping them
    # merged is how a green pre-flight came to be followed by a guaranteed deploy failure
    # -- the privilege check passes while the object is absent. Only meaningful for a run
    # that must FIND them (see PrerequisiteCheckRequest.provisions_replication).
    CDC_REPLICATION_OBJECTS = "CDC_REPLICATION_OBJECTS"


class PrerequisiteResult(BaseModel):
    """Result of one prerequisite check.

    ``required`` marks whether a ``FAIL`` here gates progression. ``detail`` and
    ``remediation`` are English, user-facing, and credential-free (Property 7):
    ``detail`` describes what was observed and ``remediation`` is the actionable
    next step on FAIL/WARN. ``target`` names the subject (e.g. the table) for
    per-table checks.
    """

    model_config = ConfigDict(extra="forbid")

    check_id: PrerequisiteCheckId
    title: str = Field(min_length=1, description="English, user-facing check title.")
    status: PrerequisiteStatus
    required: bool = True
    target: Optional[str] = None
    detail: str = ""
    remediation: str = ""
    # Set ONLY by the FAILs a re-snapshot genuinely repairs, so the UI can offer that
    # affordance beside exactly those rows. An absent publication and a recorded-but-missing
    # slot qualify; a publication that EXISTS but omits tables or narrows its publish list
    # does NOT.
    #
    # CORRECTION to the reason previously recorded here ("Debezium's `filtered` autocreate
    # does not alter an existing publication"): it DOES. The shipped plugin
    # (debezium-connector-postgres-2.7.4) special-cases FILTERED in initPublication() and
    # issues `ALTER PUBLICATION <name> SET TABLE <table.include.list>` when the publication
    # already exists, so a coverage gap would in fact be repaired by a re-snapshot start.
    # The conservative grading STAYS anyway, deliberately: we have not verified that ALTER
    # against a live source ourselves, and "let the connector silently rewrite a publication
    # that already exists on your database" is not a remedy this tool should recommend when
    # the alternative is one explicit statement the operator runs knowingly. Widen this only
    # with a live verification behind it.
    #
    # A discriminator, not a text match: matching on detail wording would be fragile.
    resolvable_by_resnapshot: bool = False
    # SOURCE_VALUE_SIZE only: each MEASURED column (of ``target``) -> whether a value
    # exceeded its limit; an unmeasured column is absent. Feeds the exclusion popup's size
    # labels, so a later prerequisite run refreshes them without re-reading the source.
    measured: Optional[dict[str, bool]] = None
    # ...and the byte limit each was measured against (a later target-type edit changes
    # the limit, and a verdict for another limit says nothing about this one).
    measured_limits: Optional[dict[str, int]] = None
    # Set ONLY on a SKIP that stands in for a source check the checker did NOT run because
    # SOURCE_REACHABLE failed. Probing an unreachable source anyway turned every one of its
    # errors into a confident verdict -- "Missing privileges: SELECT, REPLICATION CLIENT,
    # REPLICATION SLAVE", "not ROW/FULL", "gtid_mode is not ON" on a source that had all of
    # them -- each with a remediation for a problem that did not exist. Distinguishes "did
    # not run" from "does not apply to this mode", which read the same as a bare SKIP. A
    # discriminator, not a text match (same reason as resolvable_by_resnapshot).
    not_checked: bool = False


class PrerequisiteCheckRequest(BaseModel):
    """Input for a prerequisite run: the mode and the resolved selected tables.

    ``tables`` carries the qualified ``database.table`` names of the resolved
    selection (from :class:`~dsql_migrator.core.table_selection.TableSelector`).
    Source/target connection access is supplied to the checker separately as
    read-only probes, never stored here as secrets (Property 7).

    ``source_type`` selects the engine-specific checks: the CDC-only checks are
    MySQL binlog/GTID today, so a PostgreSQL source reports them as not-applicable
    and gets an honest "CDC not yet supported" INFO instead of MySQL checks that
    would falsely FAIL. Defaults to MySQL so existing callers are unchanged.

    ``provisions_replication`` is True when THIS run creates the PostgreSQL CDC
    publication + replication slot itself, so they must NOT exist yet; False when the run
    must find them already on the source. The mode enum cannot express this -- both
    "CDC only" and "Full load + CDC" map to :attr:`MigrationMode.CDC` -- and getting it
    wrong would break the one path that works, so it is an explicit field. Defaults True
    so MySQL and every existing caller are unchanged and the check can never block them.

    ``cdc_stack_name`` derives the expected publication / slot names for that check.
    """

    model_config = ConfigDict(extra="forbid")

    mode: MigrationMode
    tables: list[str] = Field(default_factory=list)
    source_type: SourceType = SourceType.MYSQL
    provisions_replication: bool = True
    cdc_stack_name: str = ""
    cdc_start_resnapshots: bool = False
    # The connector's re-key map: qualified table -> the composite Aurora DSQL primary key
    # (sent as message.key.columns, or as SinkKeyColumns on a v51+ stack). Needed because a
    # re-keyed table's DELETE can be silently lost unless the source's REPLICA IDENTITY can
    # supply every key column, and the checker cannot derive this map -- it comes from the
    # APPLIED target DDL. Empty means no table was re-keyed.
    message_key_columns: dict[str, list[str]] = Field(default_factory=dict)
    # G147 (MySQL CDC): this migration's Full Load records CDC's start point and makes it
    # exact (Full load + CDC: its first run and every Re-run Full Load / Re-run all tables), so
    # START_POINT_FENCE is graded; False (CDC only, which runs no Full Load) SKIPs it, and the
    # FOREIGN_KEY_TYPES rows of either engine then offer no load.
    # Defaults True so every existing caller keeps the graded row.
    records_start_point: bool = True
    # G17 (PostgreSQL, Full load + CDC after its Full Load, before CDC starts): selected
    # tables the Full Load did not load and CDC does not capture yet. Their guarded load
    # (Retry unfinished tables) adds them to CDC's publication before their copy starts, so
    # the existence check does not count them as missing from it.
    cdc_pending_tables: list[str] = Field(default_factory=list)
    # The tables this migration's Full Load has loaded. FOREIGN_KEY_TYPES then judges what the
    # target holds, not the DDL, and never says to replace one.
    loaded_tables: list[str] = Field(default_factory=list)


class PrerequisiteReport(BaseModel):
    """All prerequisite results for a mode, with the gating verdict.

    ``can_proceed`` is ``True`` iff no ``required`` check is ``FAIL`` (Property
    14). Use :meth:`build` to compute it from a list of results.

    ``plugin_tier``: the tier of the CDC plugins the checks judged (core.cdc
    ``plugin_value_tier``), where a result depends on it; ``None`` when none does.
    """

    model_config = ConfigDict(extra="forbid")

    mode: MigrationMode
    results: list[PrerequisiteResult] = Field(default_factory=list)
    can_proceed: bool = False
    plugin_tier: Optional[str] = None

    @classmethod
    def build(
        cls, mode: "MigrationMode", results: list["PrerequisiteResult"]
    ) -> "PrerequisiteReport":
        """Build a report and compute ``can_proceed`` from the results.

        ``can_proceed`` is ``True`` only when every required check passed (no
        required check is ``FAIL``); ``WARN``/``SKIP`` and non-required failures
        never block progression (Property 14).
        """
        results = list(results)
        can_proceed = not any(
            r.required and r.status == PrerequisiteStatus.FAIL for r in results
        )
        return cls(mode=mode, results=results, can_proceed=can_proceed)


class DataErrorRecord(BaseModel):
    """One data error captured during a load (Full Load or CDC).

    ``message`` is English and credential-free; row values and secret columns are
    never stored in plaintext (Property 7). ``pk`` is the failing row's
    primary-key value when known, and ``chunk_id`` ties the error to a load
    chunk when applicable.
    """

    model_config = ConfigDict(extra="forbid")

    table: str = Field(min_length=1)
    pk: Optional[str] = None
    chunk_id: Optional[str] = None
    error_code: Optional[str] = None
    message: str = Field(min_length=1)
    occurred_at: datetime


class ErrorLogSummary(BaseModel):
    """UI summary of captured data errors for a job (Property 15).

    ``total_errors`` equals the sum of ``errors_by_table`` values, and
    ``log_available`` indicates whether a downloadable artifact exists (i.e.
    there is at least one error).
    """

    model_config = ConfigDict(extra="forbid")

    total_errors: int = Field(default=0, ge=0)
    errors_by_table: dict[str, int] = Field(default_factory=dict)
    log_available: bool = False


# ---------------------------------------------------------------------------
# Unified monitoring view (Full Load + CDC, single normalized shape)
# ---------------------------------------------------------------------------


class LoadKind(str, Enum):
    """Which load a :class:`LoadStatusView` describes."""

    FULL_LOAD = "FULL_LOAD"
    CDC = "CDC"


class TableStatusRow(BaseModel):
    """One table's live status, the shared row shape for both load modes.

    ``state`` is the per-table status (``PENDING``/``IN_PROGRESS``/``DONE``/
    ``FAILED`` for Full Load; ``RUNNING``/``FAILED`` for CDC). ``rows_loaded`` is
    populated for Full Load; ``errors`` comes from the single
    :class:`ErrorLogSummary` (Req 13.2).
    """

    model_config = ConfigDict(extra="forbid")

    table: str = Field(min_length=1)
    state: str = Field(min_length=1)
    rows_loaded: Optional[int] = Field(default=None, ge=0)
    errors: int = Field(default=0, ge=0)


class SchemaDriftSummary(BaseModel):
    """One (table, drift-kind) group of classified CDC dead letters (Req 12 CDC monitoring).

    CDC does not propagate DDL: when the source alters a table, the target is
    unchanged and the first row written under the new source schema is rejected by
    DSQL and dead-lettered. Grouping those quarantines by the record-level ``kind``
    (``core.cdc.classify_schema_drift`` over the SQLSTATE and, for a 23502, the reason's
    record shape) turns an opaque DLQ count into an actionable "a column was added / got no
    value / the key no longer matches ... on <table>" signal. Not every kind is a source DDL
    change (a TRUNCATE, a missing TARGET table, a value its column cannot hold). ``kind`` is
    the string value of ``core.cdc.SchemaDriftKind`` (this module cannot import cdc.py -- cdc
    imports models -- so it is stored as its ``str`` value, which the UI maps to a label).
    Detection only; recovery stays operator-driven (Property 6). Transient: rebuilt from the
    error log, never persisted.
    """

    model_config = ConfigDict(extra="forbid")

    table: str = Field(min_length=1)
    kind: str = Field(min_length=1)
    count: int = Field(ge=1)
    # Value-free identifiers the group's reasons name (bounded, first-seen order), per kind:
    # ``value-does-not-fit`` the ``"<column> <type>"`` the sink's refusal named and each one
    # the column note of a 22001 / 22003 named (sink plugin v59+), the sink's first;
    # ``nullability-change`` the column sent as NULL; ``drop-column`` the column ONLY when the
    # record proves it was not sent; ``check-violation`` the constraint name;
    # ``unique-conflict`` the unique index the 23505 named. Other kinds: none.
    # Never a value.
    columns: list[str] = Field(default_factory=list)
    # ``value-does-not-fit`` only: the ``"<column> <type>"`` the sink's OWN refusals named
    # (bounded, first-seen order), never a 22001 / 22003 note's, so the banner explains the
    # sink's refusal (a MySQL TIME duration, or a boolean / rounded number) by its own columns.
    sink_columns: list[str] = Field(default_factory=list)
    # The distinct normalized codes in the group, sorted (e.g. ``["22003",
    # "VALUE_DOES_NOT_FIT"]``), so the banner can say whether Aurora DSQL rejected the value
    # or the sink refused it first.
    codes: list[str] = Field(default_factory=list)


class CdcDlqLedgerEntry(BaseModel):
    """One table's running tally of CDC dead letters, kept across app restarts.

    The dead-letter RECORDS live only in the in-memory error log, and the persisted DLQ
    read cursor stops a restarted session from ever reading them again -- so without this
    tally a restart made every earlier dead letter vanish from the cut-over decision. It
    is the per-table memory the cut-over gate (``ui/cdc_dlq_gate.py``) reads: how many
    records the stream set aside for the table, when the latest one was logged (the MSK
    Connect worker / CloudWatch clock), and which drift kinds they revealed. Value-free
    (Property 7) and bounded: one entry per table, at most a handful of kind labels.
    """

    model_config = ConfigDict(extra="forbid", frozen=True)

    count: int = Field(default=0, ge=0)
    last_at: Optional[datetime] = None
    # ``core.cdc.SchemaDriftKind`` values (plus ``"oversized-value"``), sorted, unique.
    kinds: list[str] = Field(default_factory=list)


class CdcDlqWaiver(BaseModel):
    """The operator's recorded decision to cut over without the full CDC dead-letter check.

    Scoped, never sticky: ``tables`` maps each table whose dead letters Validation could not
    prove (not in the report, or inside an accepted gap) to the record count seen when the
    decision was made, and ``read_problem`` names the dead-letter-queue read problem that was
    accepted (``"failed"`` / ``"incomplete"`` / ``"partial-history"``), if any. A later dead
    letter for such a table, a new such table or a different read problem re-opens the check
    -- once the queue can be read: while a ``"failed"`` read keeps failing, no newer dead
    letter can be seen at all. It never covers a table that can simply be re-checked by
    CHECKSUM, and never a Validation mismatch.
    """

    model_config = ConfigDict(extra="forbid", frozen=True)

    tables: dict[str, int] = Field(default_factory=dict)
    read_problem: Optional[str] = None
    waived_at: datetime


class CdcReplicaIdentityFinding(BaseModel):
    """A re-keyed PostgreSQL table whose REPLICA IDENTITY was read below FULL while CDC ran.

    A table CDC re-keys (its composite key adds a column outside the source primary key)
    needs REPLICA IDENTITY FULL on the table and every partition, or a DELETE does not carry
    that column and can fail to remove its row on Aurora DSQL -- silently, with no dead letter
    (on older CDC infrastructure, and on v51+ until the source-key unique index is valid). The
    Start prerequisite checks it once; the runtime re-check (``ui/cdc_replica_identity_gate``)
    re-reads it while CDC runs and records each drop here, kept across restarts. OPEN
    (``restored_at`` None) holds Cut over outright; once restored (``restored_by`` "full",
    or "not-rekeyed" when CDC stopped re-keying the table) Cut over waits for a CHECKSUM
    match started after ``restored_at``. Value-free (Property 7): table and partition names,
    identity codes and times only. Frozen, replaced on every change.
    """

    model_config = ConfigDict(extra="forbid", frozen=True)

    key_columns: list[str]
    primary_key: list[str] = Field(default_factory=list)
    first_weak_at: datetime
    restored_at: Optional[datetime] = None
    restored_by: Optional[Literal["full", "not-rekeyed"]] = None
    # pg_class.relreplident of the table itself at the latest weak read ('d'/'n'/'i'/'f').
    identity: str = ""
    weak_partitions: int = Field(default=0, ge=0)
    weak_partition_names: list[str] = Field(default_factory=list, max_length=5)

    @property
    def missing(self) -> list[str]:
        """The composite-key columns outside the source primary key (what a DELETE lacks)."""
        pk = set(self.primary_key)
        return [c for c in self.key_columns if c not in pk]

    @property
    def key_omits_source_pk(self) -> bool:
        """The key does not contain the whole source primary key (a wrong-row DELETE risk)."""
        return not set(self.primary_key) <= set(self.key_columns)


class CdcReplicaIdentityWaiver(BaseModel):
    """The operator's recorded decision to cut over without CHECKSUM proof for re-keyed tables
    whose REPLICA IDENTITY was below FULL earlier and that Validation cannot prove (left out of
    the report, or inside an accepted gap). Scoped: each table maps to the ``restored_at`` it
    was waived against, so a later drop (a new finding and a new restore) re-opens the check.
    Never covers a table whose identity is below FULL now, nor one a CHECKSUM can re-check.
    """

    model_config = ConfigDict(extra="forbid", frozen=True)

    tables: dict[str, datetime] = Field(default_factory=dict)
    waived_at: datetime


# The source-schema re-check's change kinds (core/cdc_catalog_drift.py), most severe first.
# Where the meaning matches, the value is the dead-letter banner's SchemaDriftKind value
# ("key-change", "type-change", "drop-column", "nullability-change", "add-column" are both:
# a 42P10 / NULL-sent 23502 dead letter carries the same kind as the re-check's finding, so
# the two dedupe); the TARGET-side "missing-table" kind is never reused (a source table that
# is gone is its own kind).
CatalogDriftKind = Literal[
    "source-table-missing",
    "key-change",
    "type-change",
    "drop-column",
    "rename-column",
    "nullability-change",
    "add-column",
    "definition-change",
]


class CdcCatalogDriftChange(BaseModel):
    """One difference between a captured table's live source definition and its baseline.

    Value-free (Property 7): a column name, catalog type text (``COLUMN_TYPE`` /
    ``format_type``, cut to 60 characters), a NULL rule or a primary-key column list -- never
    a row value. ``column`` is the old name of a renamed column (``after`` its new name);
    ``generated`` marks an added column the source computes.
    """

    model_config = ConfigDict(extra="forbid", frozen=True)

    kind: CatalogDriftKind
    column: Optional[str] = None
    before: Optional[str] = None
    after: Optional[str] = None
    generated: bool = False


class CdcCatalogDriftFinding(BaseModel):
    """A captured table whose source definition stopped matching the migration's baseline
    while CDC ran -- a change no rejected row reveals (a dropped nullable column, a widened
    type, a renamed table, ...).

    The runtime re-check (``ui/cdc_catalog_drift_gate``) re-reads the captured tables' source
    catalog and compares it with the Step 1 inventory (plus the columns added through Fix
    target schema). OPEN (``resolved_at`` None) holds Cut over outright: a CHECKSUM can
    false-match while the inventory still has the old shape. Resolved by a read that shows
    the live source equal to the CURRENT baseline (``"matched"``), by a Step 1 re-run that
    changed the definition it compares with (``"rebaselined"``), or because the table left
    the Step 1 inventory (``"not-in-inventory"``); Cut over then waits for a CHECKSUM match
    started after ``resolved_at``. Kept across restarts, cleared only by Start over. At most
    six changes are kept (``more_changes`` counts the rest). Frozen, replaced on every change.
    """

    model_config = ConfigDict(extra="forbid", frozen=True)

    kinds: list[CatalogDriftKind] = Field(min_length=1)
    changes: list[CdcCatalogDriftChange] = Field(default_factory=list, max_length=6)
    more_changes: int = Field(default=0, ge=0)
    # Fix target schema… has something to apply or explain for this table (the shared
    # plan's offers_fix): no key change or renamed key column, not only generated adds, and
    # the table is present on the source.
    fixable: bool = False
    first_seen_at: datetime
    resolved_at: Optional[datetime] = None
    resolved_by: Optional[Literal["matched", "rebaselined", "not-in-inventory"]] = None


class CdcCatalogDriftWaiver(BaseModel):
    """The operator's recorded decision to cut over without CHECKSUM proof for tables whose
    source schema changed while CDC ran and that Validation cannot prove (left out of the
    report, no longer in the Step 1 inventory, or inside an accepted gap). Scoped: each table
    maps to the ``resolved_at`` it was waived against, so a new change re-opens the check.
    """

    model_config = ConfigDict(extra="forbid", frozen=True)

    tables: dict[str, datetime] = Field(default_factory=dict)
    waived_at: datetime


class LoadStatusView(BaseModel):
    """Normalized monitoring read-model rendered identically for Full Load/CDC.

    The control plane builds this from existing signals (Job progress, the single
    error log, and—-for CDC—-managed connector/CloudWatch metrics) so one UI
    component renders both modes without duplication (Req 13.1/13.4). Full Load
    populates ``progress_pct``/``tables_done``/``tables_failed`` (terminal); CDC
    populates ``lag_seconds``/``caught_up_to``/``connector_states``/``dlq_depth``
    (continuous). ``error_summary`` is the single error path shared by both.
    """

    model_config = ConfigDict(extra="forbid")

    kind: LoadKind
    tables: list[TableStatusRow] = Field(default_factory=list)
    # Full Load (terminal)
    progress_pct: Optional[float] = Field(default=None, ge=0.0, le=100.0)
    tables_done: int = Field(default=0, ge=0)
    tables_failed: int = Field(default=0, ge=0)
    # CDC (continuous) — read from managed signals, never computed (Req 13.5)
    lag_seconds: Optional[float] = Field(default=None, ge=0.0)
    caught_up_to: Optional[datetime] = None
    connector_states: dict[str, str] = Field(default_factory=dict)
    dlq_depth: Optional[int] = Field(default=None, ge=0)
    # Source-schema-drift groups derived from the CDC DLQ (empty = none detected).
    # A non-empty list means the source ran DDL the target has not caught up to.
    schema_drift: list[SchemaDriftSummary] = Field(default_factory=list)
    # Single error path shared by Full Load and CDC (Req 13.2)
    error_summary: Optional[ErrorLogSummary] = None


# ---------------------------------------------------------------------------
# Workflow steps
# ---------------------------------------------------------------------------


class StepStatus(str, Enum):
    """Status of a top-level workflow step."""

    NOT_STARTED = "NOT_STARTED"
    IN_PROGRESS = "IN_PROGRESS"
    DONE = "DONE"
    FAILED = "FAILED"


class WorkflowState(BaseModel):
    """Status of the top-level migration steps shown in the UI."""

    model_config = ConfigDict(extra="forbid")

    # RETIRED step, kept for back-compat ONLY -- do NOT remove. This model is
    # ``extra="forbid"``, so dropping the field would make every already-persisted
    # snapshot that names it fail to validate. It was the first post-Connect step
    # (choose the migration pattern, optionally provision CDC infra early); the
    # pattern is now chosen on Data Migration, which also owns the CDC-infra deploy.
    # Same treatment as ``data_migration`` below.
    migration_plan: StepStatus = StepStatus.NOT_STARTED
    evaluation: StepStatus = StepStatus.NOT_STARTED
    schema_conversion: StepStatus = StepStatus.NOT_STARTED
    # Data Migration is split into two independent sub-steps: a one-shot Full
    # Load and an optional continuous CDC. Either, both, or neither may run; they
    # depend on Schema Conversion, not on each other. ``data_migration`` is kept
    # for back-compat with older persisted snapshots and is no longer a step.
    data_migration: StepStatus = StepStatus.NOT_STARTED
    full_load: StepStatus = StepStatus.NOT_STARTED
    cdc: StepStatus = StepStatus.NOT_STARTED
    validation: StepStatus = StepStatus.NOT_STARTED
    # Cut over: the final step guiding the operator through switching the
    # application from the source database to DSQL. The tool cannot run/verify it, so it is
    # marked DONE by the user acknowledging the cut-over. Prerequisite: Validation.
    # Defaults NOT_STARTED; older snapshots lacking it still load.
    cut_over: StepStatus = StepStatus.NOT_STARTED


# ---------------------------------------------------------------------------
# AI-assisted conversion (optional, augmenting)
# ---------------------------------------------------------------------------


class AiAssistConfig(BaseModel):
    """User-controlled settings for the optional AI-assisted conversion (Req 11).

    AI assist augments the deterministic (sqlglot) conversion path; it never
    replaces it. It is opt-in: ``enabled`` defaults to ``False`` so the workflow
    runs the deterministic-only path unless the user explicitly turns it on
    (Requirements 11.1, 11.2). ``model_id`` maps to the ``BEDROCK_MODEL_ID``
    setting (default ``global.anthropic.claude-sonnet-5``) and ``region`` to
    ``BEDROCK_REGION`` (Requirements 11.3, 11.4); neither carries any credential
    value. The default must be a real Bedrock model / inference-profile id (it is
    passed verbatim as ``modelId`` to ``invoke_model``), not a display name.
    """

    model_config = ConfigDict(extra="forbid")

    enabled: bool = False
    model_id: str = Field(
        default="global.anthropic.claude-sonnet-5",
        min_length=1,
        description="Bedrock model id to use (config key: BEDROCK_MODEL_ID).",
    )
    region: Optional[str] = Field(
        default=None, description="Bedrock region (config key: BEDROCK_REGION)."
    )


class AiScope(BaseModel):
    """The current subject of the persistent AI assistant panel.

    A "scope" is what the assistant is grounded on right now -- a specific object,
    a validation result, a Full Load failure, etc. It carries only display metadata
    (labels the panel shows) and a stable ``scope_id`` used to detect when the user
    deep-links into a NEW subject (so the panel inserts a divider). It holds NO
    credentials and NO row data (Property 7); the streamer that actually answers is
    a live callable held by the panel, not persisted here.
    """

    model_config = ConfigDict(extra="forbid")

    scope_id: str = Field(min_length=1)
    title: str = ""
    subtitle: str = ""
    chip: str = ""


class AiConversation(BaseModel):
    """The persistent AI assistant transcript for one UI session.

    This is the SOURCE OF TRUTH the panel renders from, held on the session state
    (server-side, keyed by the cookie-stable session id), so the conversation
    survives closing/reopening the panel, navigating between steps, and a browser
    refresh/reconnect. It is ALSO persisted in the durable session snapshot
    (``SessionSnapshot.ai_conversation``, bounded to the most recent messages), so it
    survives an app restart / crash too -- not just a refresh. It holds no credentials
    or row data (Property 7), which is what makes persisting it safe. ``messages`` is
    the running transcript (``{"role", "text", ...}`` turns + activity events);
    ``active_scope`` is the current subject; ``visible`` is whether the panel is open.
    Cleared only by Start over (``SessionConnectionState.clear`` + snapshot delete).
    """

    model_config = ConfigDict(extra="forbid")

    messages: list[dict] = Field(default_factory=list)
    active_scope: Optional[AiScope] = None
    visible: bool = False

    def reset(self) -> None:
        """Clear the transcript IN PLACE (Start over) rather than replacing the object.

        The persistent AI panel captures THIS instance by reference when it is built
        (it is not rebuilt on Start over), so replacing ``session.ai_conversation`` with
        a new object would orphan the panel's reference and leave the stale transcript
        on screen. Mutating in place keeps that reference valid; the panel then clears
        its rendered bubbles via its own ``reset()``.
        """
        self.messages.clear()
        self.active_scope = None
        self.visible = False


class MigrationContext(BaseModel):
    """A credential-free snapshot of where the migration is, for the AI panel.

    Phase 1 uses this only for the panel's baseline context chip ("what the
    assistant can see right now") and as the foundation for later cross-step
    grounding. It is assembled by the shell from deterministic session/workflow
    state and carries NO credentials or row data (Property 7).
    """

    model_config = ConfigDict(extra="forbid")

    current_step: str = ""
    migration_type: str = ""
    summary: str = ""


class AiAccessCheckResult(BaseModel):
    """Outcome of the "Verify AI access" Bedrock preflight (Req 11.13, 11.14).

    A lightweight, non-blocking check of whether the configured model
    (``BEDROCK_MODEL_ID``) and region (``BEDROCK_REGION``) can be reached via
    Amazon Bedrock ``InvokeModel``. ``ok`` is ``True`` only when the preflight
    succeeded (the model answered just now -- in a new account that can still be
    temporary, see the ``OK`` detail); otherwise ``reason`` names the specific
    failure (``ACCESS_DENIED`` / ``MODEL_AGREEMENT_REQUIRED`` /
    ``MODEL_NOT_ENABLED`` / ``THROTTLED`` / ``UNKNOWN``) and ``detail`` is a
    credential-free, actionable next-step message (Requirement 11.15 / Property
    7). ``MODEL_AGREEMENT_REQUIRED`` means the model's AWS Marketplace
    subscription (its agreement) is missing or failed for the account.
    ``model_id`` and ``region`` echo the configuration the check ran against.
    This only reports connectivity/permission.
    """

    model_config = ConfigDict(extra="forbid")

    ok: bool
    reason: Literal[
        "OK",
        "ACCESS_DENIED",
        "MODEL_AGREEMENT_REQUIRED",
        "MODEL_NOT_ENABLED",
        "THROTTLED",
        "UNKNOWN",
    ]
    detail: str = ""
    model_id: str = Field(min_length=1)
    region: Optional[str] = None


# ---------------------------------------------------------------------------
# Consistency validation
# ---------------------------------------------------------------------------


class ValidationMode(str, Enum):
    """How strictly the validator compares source and target data (Req 6.1/6.2).

    - ``ROW_COUNT``: compare per-table row counts only (cheap).
    - ``CHECKSUM``: also compare an order-independent per-table data checksum, so
      a reported match means the data itself is equal (Property 9).
    """

    ROW_COUNT = "ROW_COUNT"
    CHECKSUM = "CHECKSUM"


class RowDiffKind(str, Enum):
    """How a sampled primary key diverges between source and target (dev diag)."""

    MISSING_ON_TARGET = "MISSING_ON_TARGET"  # PK present on source, absent on target
    EXTRA_ON_TARGET = "EXTRA_ON_TARGET"      # PK present on target, absent on source
    VALUE_MISMATCH = "VALUE_MISMATCH"        # PK on both sides, per-row checksum differs


class RowDiffFinding(BaseModel):
    """One sampled primary key that diverges between source and target.

    A diagnostic detail that explains an already-failed table-level check by
    naming WHICH primary keys differ. Carries the primary-key value and the
    per-row checksum token on each side -- never the row's column VALUES, which
    could be PII (Property 7). A natural-key primary key is itself the operator's
    risk; the feature is dev-gated and default-off.
    """

    model_config = ConfigDict(extra="forbid")

    pk: str  # an empty string is a key too
    kind: RowDiffKind
    source_checksum: Optional[str] = None
    target_checksum: Optional[str] = None


class RowDiffSample(BaseModel):
    """A bounded sample of diverging primary keys for one mismatched table.

    Computed ONLY for a table that already failed the table-level check, ONLY at
    Validation time, and bounded to ``sample_size`` rows (``ORDER BY pk LIMIT N``)
    so it never scans a large table. It is an explanatory SAMPLE, not the verdict:
    the verdict is the table-level checksum, and ``truncated`` flags that more
    diffs may exist beyond the sampled window.
    """

    model_config = ConfigDict(extra="forbid")

    pk_column: str = Field(min_length=1)
    sample_size: int = Field(ge=0)
    truncated: bool = False
    findings: list["RowDiffFinding"] = Field(default_factory=list)


class ReconcileResult(BaseModel):
    """Full primary-key set reconciliation between source and target for one table.

    Stronger than a row ``COUNT(*)``: every primary key on both sides is compared
    (via a bounded, streaming keyset merge that never materializes a whole table)
    to report the EXACT divergence for a pre-cut-over readiness check. This is the
    "no mismatched records" guarantee Validation makes before cut-over:

    - ``missing_on_target`` -- PKs present on the source but absent on the target
      (rows that never landed: a lost Full Load row, or an INSERT that CDC has not
      yet replicated).
    - ``extra_on_target`` -- PKs present on the target but absent on the source (a
      source ``DELETE`` that CDC has not yet replicated, or a stray row).

    A table is reconciled (``consistent``) only when BOTH counts are zero. The
    sample PK lists are bounded (``*_sample``) so a large divergence never bloats
    the report, and ``sample_truncated`` flags that more PKs diverge than are
    listed. Only primary-key VALUES are carried, never row column values
    (Property 7); reconciliation is limited to a single-column PK that is an integer, or
    16 bytes held as a uuid (``validation_sql.reconcilable_pk_column``), so
    the merge order is well-defined cross-engine and never scans a large table.
    """

    model_config = ConfigDict(extra="forbid")

    pk_column: str = Field(min_length=1)
    source_count: int = Field(ge=0)
    target_count: int = Field(ge=0)
    missing_on_target: int = Field(default=0, ge=0)
    extra_on_target: int = Field(default=0, ge=0)
    missing_sample: list[str] = Field(default_factory=list)
    extra_sample: list[str] = Field(default_factory=list)
    sample_truncated: bool = False
    consistent: bool = True


class TableValidationResult(BaseModel):
    """Per-table source/target comparison outcome (Requirements 6.1, 6.2).

    ``matched`` is the table-level verdict and is ``True`` only when the row
    counts are equal, (in :attr:`ValidationMode.CHECKSUM` mode) the checksums are
    equal, the full PK reconciliation (when run) found no missing/extra rows, the
    table did not error, and its orphan check (when requested) could run. This makes
    a reported match sound: a ``True`` here never hides an unequal row count/checksum,
    a divergent record, or a table that could not be compared (Property 9).
    """

    model_config = ConfigDict(extra="forbid")

    table: str = Field(min_length=1)
    source_row_count: int = Field(ge=0)
    target_row_count: int = Field(ge=0)
    row_count_match: bool
    source_checksum: Optional[str] = None
    target_checksum: Optional[str] = None
    checksum_match: Optional[bool] = None
    matched: bool
    # Columns OMITTED from the CHECKSUM because no byte-identical cross-engine text form
    # exists: JSON always, plus FLOAT/DOUBLE for a MySQL source only (a PostgreSQL
    # source's floats are compared -- one to_jsonb expression renders both ends), and a few
    # columns whose target type was edited (see validation_sql._checksum_omits_column, the
    # single definition of this set).
    # A difference confined to such a NON-KEY column is
    # NOT detected by any mode (row count is invariant under an in-place edit; reconcile
    # compares PK presence, not values), so a CHECKSUM match means "every column EXCEPT
    # these was value-compared". Surfaced in the report/UI so it is not read as "every
    # column verified". Empty unless the CHECKSUM ran and a table has such a column.
    checksum_excluded_columns: list[str] = Field(default_factory=list)
    # Columns the OPERATOR excluded from the migration itself (the oversized-LOB
    # exclusion), so they hold NO data on the target at all. Validation correctly skips
    # them -- comparing a never-written column would be a guaranteed false mismatch --
    # but that removal happens before the comparison, so it cannot appear in
    # ``checksum_excluded_columns`` above. Recorded separately because the reason and the
    # remedy differ: a float/json omission is a cross-engine rendering limit, whereas
    # this is a deliberate, permanent data gap that the sign-off report must state.
    # Reported in every mode (not just CHECKSUM) since the gap is mode-independent.
    migration_excluded_columns: list[str] = Field(default_factory=list)
    # Dev-only diagnostic sample of diverging PKs, populated only when this table
    # did NOT match AND the row-diff sample size is configured > 0. None otherwise.
    row_diff_sample: Optional["RowDiffSample"] = None
    # Full PK-set reconciliation for this table (record-level missing/extra), when
    # the reconciliation pass ran and the table's PK is eligible. None otherwise.
    reconcile: Optional["ReconcileResult"] = None
    # True when this table's primary key is a single column that both ends order alike, i.e.
    # record-level reconciliation COULD run for it (``reconcilable_pk_column``). Independent of
    # whether it actually ran: a fast-sweep count-verified table is still applicable.
    # Lets the report distinguish "reconciliation was requested but no table was
    # eligible" (a false-match risk: a row-count match does NOT prove the record sets
    # match) from "reconciliation was turned off", so the former is never presented as a
    # clean pass. Defaults False so an errored/legacy result reads as not-applicable.
    reconcile_applicable: bool = False
    # Per-table error message: set when THIS table's comparison failed (e.g. it is
    # absent on the target, or a query errored), so one bad table is isolated and
    # reported instead of aborting the whole validation run. None on success.
    error: Optional[str] = None
    # True when ``error`` is a connection that Aurora DSQL did not give, or that was lost and not
    # opened again. The run that made this result then writes nothing to Aurora DSQL after its
    # comparison. A fact of that run only, so it is in no saved or exported report.
    target_unreachable: bool = Field(default=False, exclude=True)
    # Why the orphan check of this table's foreign key(s) could not run (G140): the table is
    # not matched while it is set, but the comparison itself finished, so this is kept apart
    # from ``error`` -- the counts and the row-count / CHECKSUM verdicts above stay true and
    # visible. Left OUT of the payload while unset, so a report still loads on an older
    # build: this model is extra="forbid".
    orphan_check_error: Optional[str] = Field(default=None, exclude_if=lambda v: not v)
    # True when the fast sweep (deep-check only on count mismatch) verified this
    # table by ROW COUNT alone and skipped the checksum/reconciliation because the
    # counts agreed. Lets the UI label it "verified by count" honestly -- distinct
    # from a composite-PK reconcile skip -- so a count-only pass is never shown as a
    # full record-level match. ``matched`` then means "counts equal", not "rows
    # proven identical".
    deep_checks_skipped: bool = False
    # Rows the migration PERMANENTLY DROPPED for this table -- populated by the Full Load
    # per-row quarantine only; 0 when none or unknown. CDC dead letters are NOT counted
    # here: they gate cut over through the per-table dead-letter ledger instead
    # (``ui/cdc_dlq_gate.py``), which holds each such table until it matches in a
    # CHECKSUM comparison started after its last dead letter. Carried here so a target
    # deficit can be attributed instead of leaving the operator to reconstruct it by
    # hand from the error log. Never changes ``matched`` -- the rows really are absent --
    # it only explains WHY, so an expected gap is distinguishable from unexplained loss.
    rows_quarantined: int = Field(default=0, ge=0)
    # The column-exclusion NULL proof, counted in the SAME target pass that produces
    # ``target_row_count`` (no extra scan). ``excluded_nonnull_counts``: per excluded
    # column the tool writes as NULL, the rows holding a value there (expected 0).
    # ``legacy_nonnull_counts``: per legacy entry (excluded before the NULL overlay; its
    # rows take the target DEFAULT) -- information only, never a mismatch. Both empty
    # when the table has no such column.
    excluded_nonnull_counts: dict[str, int] = Field(default_factory=dict)
    legacy_nonnull_counts: dict[str, int] = Field(default_factory=dict)
    # "complete" -- the counts above cover every row; "not_determined" -- they do not
    # (``proof_reason``: query_error | catalog_unreadable | table_error | incomplete);
    # None -- no proof column for this table.
    proof_state: Optional[Literal["complete", "not_determined"]] = None
    proof_reason: Optional[
        Literal["query_error", "catalog_unreadable", "table_error", "incomplete"]
    ] = None
    # True when a complete proof found values in a NULL column under a policy that
    # makes that a mismatch (a Full Load type); ``matched`` is then False.
    excluded_values_block: bool = False
    # Excluded columns not on the Aurora DSQL table at all (nothing was written there);
    # never named in any SQL.
    proof_absent_columns: list[str] = Field(default_factory=list)

    @classmethod
    def not_compared(cls, table: str, error: str, **fields: Any) -> "TableValidationResult":
        """The result of a table that could not be compared, for the reason ``error``."""
        return cls(
            table=table,
            source_row_count=0,
            target_row_count=0,
            row_count_match=False,
            matched=False,
            error=error,
            **fields,
        )

    @property
    def deficit(self) -> int:
        """Rows the target is short of the source (0 when equal or in surplus)."""
        return max(0, self.source_row_count - self.target_row_count)

    @property
    def deficit_explained_by_quarantine(self) -> bool:
        """True when the target's shortfall is EXACTLY the rows known to be dropped.

        Requires an exact match, not merely "some rows were quarantined": a table that
        dropped 1 row but is 4 rows short has 3 rows unaccounted for, and calling that
        "expected" is how a real loss would slip through the one check meant to catch
        it. A record reconciliation that ran must agree: 5 missing and 2 extra rows leave
        the same deficit as 3 dropped ones. Only meaningful when the table did not match
        and something was dropped.
        """
        return (
            not self.matched
            and self.rows_quarantined > 0
            and self.deficit == self.rows_quarantined
            and (
                self.reconcile is None
                or (
                    self.reconcile.extra_on_target == 0
                    and self.reconcile.missing_on_target == self.rows_quarantined
                )
            )
            # Values in an excluded column are not explained by dropped rows.
            and not self.excluded_values_block
            # Nor is an orphan check that could not run (G140): accepting the gap must not
            # release a table whose orphans nobody counted.
            and not self.orphan_check_error
        )

    @property
    def orphan_check_only(self) -> bool:
        """True when this table is not matched ONLY because its orphan check could not run
        (G141): the comparison finished and every check of its data passed -- the row
        counts, the CHECKSUM and the record reconciliation when they ran, the excluded
        columns' proof. That is no data mismatch, and no reload clears it: the Orphan
        records section names what to fix."""
        return (
            not self.matched
            and bool(self.orphan_check_error)
            and self.error is None
            and self.row_count_match
            and self.checksum_match is not False
            and (self.reconcile is None or self.reconcile.consistent)
            and not self.excluded_values_block
        )


class OrphanFinding(BaseModel):
    """An orphan-record finding on the target for a preserved referential rule.

    Records child rows whose foreign-key value has no matching parent row on the
    target (Requirement 6.3). Aurora DSQL enforces foreign keys, but the tool applies
    them only after the load / at cut over, as ``NOT VALID`` keys Aurora DSQL then
    validates against the loaded rows (G142) -- a validation these orphans would fail --
    so this is the early warning to run before that (and the safety net when the user
    strips FKs to enforce integrity in the application). Only actual orphans (count > 0)
    are reported.
    """

    model_config = ConfigDict(extra="forbid")

    table: str = Field(min_length=1)
    foreign_key: str = Field(min_length=1)
    referenced_table: str = Field(min_length=1)
    orphan_count: int = Field(ge=1)


class UncheckedForeignKey(BaseModel):
    """A preserved foreign key the orphan check could not count (G138): its parent table
    is not on Aurora DSQL (outside the migrated tables, or missing), so there is no parent
    to look orphans up in -- and the key cannot be applied there either. Reported, never a
    verdict: it does not change the table's match or the report's ``is_match``."""

    model_config = ConfigDict(extra="forbid")

    table: str = Field(min_length=1)
    foreign_key: str = Field(min_length=1)
    referenced_table: str = Field(min_length=1)


class ForeignKeyValidationJob(BaseModel):
    """Aurora DSQL's validation of one foreign key the tool put in place (G142), kept across
    app restarts.

    "Apply foreign keys" adds each key ``NOT VALID`` (seconds: no row is read, and every new
    write is enforced from then on), then submits ``ALTER TABLE ASYNC ... VALIDATE
    CONSTRAINT``, which checks the rows already loaded as a server-side job. The verdict is
    read back from Aurora DSQL by ``job_id`` (``sys.jobs``) and ``convalidated``; this keeps
    what the screens need when that read is not possible any more: the id itself (``None``
    when the statement returned no job -- the key was already valid -- or could not be
    submitted), the job ``status`` last seen there (``"submitted"`` / ``"processing"`` /
    ``"completed"`` / ``"failed"``; Aurora DSQL drops a finished job after about 30
    minutes), a failed job's ``details`` (the error text, no key value), and the orphan
    count and the literal-free listing query that explain a failure. Value-free (Property
    7). Frozen, replaced on every change; fields are left out of the payload while unset.
    """

    model_config = ConfigDict(extra="forbid", frozen=True)

    table: str = Field(min_length=1)
    constraint: str = Field(min_length=1)
    job_id: Optional[str] = Field(default=None, exclude_if=lambda v: not v)
    status: Optional[str] = Field(default=None, exclude_if=lambda v: not v)
    details: Optional[str] = Field(default=None, exclude_if=lambda v: not v)
    # ``is None``, not falsy: an explaining count of 0 ("no such row is found now") is a
    # result, and dropping it would rerun the O(child rows) count after every restart.
    orphan_count: Optional[int] = Field(default=None, ge=0, exclude_if=lambda v: v is None)
    listing_sql: Optional[str] = Field(default=None, exclude_if=lambda v: not v)
    submitted_at: Optional[datetime] = Field(default=None, exclude_if=lambda v: not v)


class DriftReport(BaseModel):
    """Source change since the export watermark (Req 6.5).

    For a live source, validation is performed as-of the recorded watermark; this
    reports whether the source has advanced since then, so a reviewer knows the
    comparison reflects the snapshot, not necessarily the source's current state
    (Property 11).

    Drift is judged by GTID when available, else by **binlog file:position**. The
    fallback matters because it is the normal case on the primary supported source:
    RDS MySQL 8.0 cannot enable GTID, so a GTID-only comparison reported
    "unavailable" on every run and the whole section was dead weight. The watermark
    already records file:pos (and CDC already resumes from it), so the coordinate is
    there to use. ``basis`` names which one was used, so a reader is never left
    guessing what "drifted" was derived from.
    """

    model_config = ConfigDict(extra="forbid")

    watermark_gtid: Optional[str] = None
    current_gtid: Optional[str] = None
    drifted: bool = False
    # Whether ``drifted`` MEANS anything. ``drifted`` defaults to False when nothing was
    # comparable, so a machine consumer keying on it alone read "the source did not change"
    # on every PostgreSQL run -- where the MySQL probes are deliberately skipped to keep the
    # snapshot intact, so drift is never determined. The prose says "could not be
    # determined"; only the serialized field still claimed otherwise.
    #
    # Added as a SIBLING rather than making ``drifted`` nullable: an existing consumer that
    # reads ``drifted`` as a bool keeps working, and one that wants the truth has a field to
    # read. Derived from ``basis``, which already encodes it, so the two cannot disagree.
    determinable: bool = True
    detail: str = ""
    # "gtid" | "binlog" | "" (undeterminable). Defaulted so older persisted reports
    # (written before the fallback existed) still validate under extra="forbid".
    basis: str = ""
    watermark_binlog: Optional[str] = None
    current_binlog: Optional[str] = None


def drift_is_determinable(drift: "DriftReport") -> bool:
    """Whether ``drift.drifted`` means anything: a coordinate was actually compared.

    Follows the ``basis`` the core used, so a GTID-less source compared by binlog position is
    determinable. A report from before ``basis`` existed falls back to its GTID pair. The one
    rule the text report (core.validator) and the Validation panel (ui.validation.format_drift)
    word drift by.
    """
    basis = getattr(drift, "basis", "") or ""
    return bool(basis) if basis else (
        drift.watermark_gtid is not None and drift.current_gtid is not None
    )


class ValidationReport(BaseModel):
    """Result of validating migrated data against the source (Requirement 6.4).

    ``is_match`` is the overall verdict: ``True`` only when every table matched
    and no orphan records were found. Combined with the per-table soundness of
    :class:`TableValidationResult`, this guarantees a reported overall match
    reflects genuinely equal data within the compared scope (Property 9). The
    ``drift`` field reports source changes since the watermark (Property 11).
    """

    model_config = ConfigDict(extra="forbid")

    mode: ValidationMode
    items: list[TableValidationResult] = Field(default_factory=list)
    orphan_findings: list[OrphanFinding] = Field(default_factory=list)
    orphan_check_performed: bool = False
    # Foreign keys the orphan check could not count (their parent is not on Aurora DSQL).
    # Left OUT of the payload while empty, so a report still loads on an older build: this
    # model is extra="forbid".
    orphan_unchecked: list[UncheckedForeignKey] = Field(
        default_factory=list, exclude_if=lambda v: not v
    )
    drift: Optional[DriftReport] = None
    snapshot_timestamp: Optional[datetime] = None
    is_match: bool = False
    # True when the run REQUESTED record-level reconciliation, regardless of whether any
    # table was eligible for it. Distinct from "at least one table reconciled": an
    # all-UUID/composite-PK schema requests reconciliation yet reconciles zero tables, and
    # without this flag that state was misreported as "reconciliation turned off" and
    # released cut over on a bare row-count match. Defaults False so a legacy report (or a
    # run that did not request it) reads as not-requested.
    reconcile_requested: bool = False

    @classmethod
    def build(
        cls,
        *,
        mode: "ValidationMode",
        items: list["TableValidationResult"],
        orphan_findings: Optional[list["OrphanFinding"]] = None,
        orphan_check_performed: bool = False,
        drift: Optional["DriftReport"] = None,
        snapshot_timestamp: Optional[datetime] = None,
        reconcile_requested: bool = False,
        orphan_unchecked: Optional[list["UncheckedForeignKey"]] = None,
    ) -> "ValidationReport":
        """Build a report and compute the sound overall ``is_match`` verdict.

        ``is_match`` is ``True`` only when every table matched and no orphan
        findings were reported, so it never claims a match while a row
        count/checksum differs or an orphan exists (Property 9).

        ``reconcile_requested`` records whether the run asked for record-level
        reconciliation (carried as-is), so the report can tell "requested but no table
        was eligible" apart from "turned off" without inspecting per-table results.
        ``orphan_unchecked`` (carried as-is) never enters the verdict.
        """
        findings = list(orphan_findings or [])
        items = list(items)
        is_match = all(item.matched for item in items) and not findings
        return cls(
            mode=mode,
            items=items,
            orphan_findings=findings,
            orphan_check_performed=orphan_check_performed,
            orphan_unchecked=list(orphan_unchecked or []),
            drift=drift,
            snapshot_timestamp=snapshot_timestamp,
            is_match=is_match,
            reconcile_requested=reconcile_requested,
        )


__all__ = [
    "SourceConnectionConfig",
    "ConnectionResult",
    "TargetConnectionConfig",
    "ColumnDef",
    "IndexDef",
    "ForeignKeyDef",
    "CheckConstraintDef",
    "ExclusionConstraintDef",
    "TemporalKeyDef",
    "DeferrableKeyDef",
    "TableDef",
    "apply_lob_exclusions",
    "ViewDef",
    "ObjectType",
    "ObjectRef",
    "SourceInventory",
    "TargetObjectKind",
    "TargetColumnDef",
    "TargetIndexDef",
    "TargetRelation",
    "TargetSchemaNode",
    "TargetInventory",
    "ApplyMode",
    "ApplyStatus",
    "DdlPreview",
    "ApplyResult",
    "ConversionNoteKind",
    "Classification",
    "AssessmentItem",
    "AssessmentReport",
    "EffortLevel",
    "ChunkState",
    "Watermark",
    "IndexBuild",
    "IndexBuilds",
    "MigrationJob",
    "MigrationMode",
    "TableSelection",
    "PrerequisiteStatus",
    "PrerequisiteCheckId",
    "PrerequisiteResult",
    "PrerequisiteCheckRequest",
    "PrerequisiteReport",
    "DataErrorRecord",
    "ErrorLogSummary",
    "LoadKind",
    "TableStatusRow",
    "SchemaDriftSummary",
    "LoadStatusView",
    "StepStatus",
    "WorkflowState",
    "AiAssistConfig",
    "AiAccessCheckResult",
    "ValidationMode",
    "RowDiffKind",
    "RowDiffFinding",
    "RowDiffSample",
    "ReconcileResult",
    "TableValidationResult",
    "OrphanFinding",
    "UncheckedForeignKey",
    "ForeignKeyValidationJob",
    "DriftReport",
    "drift_is_determinable",
    "ValidationReport",
]
