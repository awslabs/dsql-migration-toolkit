

def test_a_unique_violation_is_classified_but_not_called_a_source_schema_change() -> None:
    """23505 is the only signal that a row may have VANISHED from the target.

    An UPDATE to a re-keyed table's leading key column is replicated as delete(old key) +
    insert(new key). The two carry different keys, so they land on different partitions and
    tasks with no ordering; while both key forms coexist the UNIQUE index over the ORIGINAL
    primary key rejects the insert with 23505. The sink treats 23505 as permanent, so the
    insert is dead-lettered with its offset committed -- and if the delete lands afterwards,
    the row is gone from the target with only an unclassified poison row to show for it.
    """
    from dsql_migrator.core.cdc import SchemaDriftKind, classify_schema_drift
    from dsql_migrator.ui.data_migration._cdc_monitoring import (
        _DRIFT_LABELS,
        _TARGET_SIDE_DRIFT_KINDS,
    )

    assert classify_schema_drift("23505") is SchemaDriftKind.UNIQUE_CONFLICT
    kind = SchemaDriftKind.UNIQUE_CONFLICT.value
    # It is NOT a source DDL change, so the banner must not announce one.
    assert kind in _TARGET_SIDE_DRIFT_KINDS
    label, body = _DRIFT_LABELS[kind]
    # The label must not assert the cause -- any unique index raises 23505, including an
    # out-of-band duplicate -- while the body must say the thing a poison row cannot: a row
    # may be MISSING, and what to do about it.
    assert "re-key" not in label.lower()
    assert "23505" in body
    # G15: an UPDATE of the leading column can leave the row missing (composite-key routing on
    # older infrastructure) or stale (no old value below FULL): both are named.
    assert "missing or stale" in body
    assert "earlier version of this tool" in body and "REPLICA IDENTITY below FULL" in body
    assert "immutable" in body or "never updates" in body

    # The structural SQLSTATEs keep their existing kinds (no reshuffling).
    assert classify_schema_drift("42703") is SchemaDriftKind.ADD_COLUMN
    assert classify_schema_drift("42P01") is SchemaDriftKind.MISSING_TABLE
    # A per-value data exception with no schema meaning is still not drift.
    assert classify_schema_drift("22P02") is None


def test_no_ui_surface_hardcodes_a_teardown_estimate() -> None:
    """Single source of truth, ENFORCED: the numbers drifted precisely because they were
    typed out per site (~15-25 / up to ~20 / ~15-45 / ~45 for one operation, all
    engine-blind).

    Checked over STRING LITERALS via the AST, excluding docstrings -- the history of this
    defect is written into several comments and docstrings, and a plain text scan flagged
    those prose mentions while missing nothing real (verified: the first version of this test
    reported three docstrings and zero rendered strings).
    """
    import ast
    import pathlib

    root = pathlib.Path(__file__).resolve().parents[1] / "src" / "dsql_migrator"
    banned = ("15–25 min", "15-25 min", "up to ~20 min", "15–45 min", "15-45 min", "~45 min")
    offenders: list[str] = []
    for path in root.rglob("*.py"):
        if path.name == "cdc.py":  # the single source of truth may name them
            continue
        text = path.read_text(encoding="utf-8")
        if not any(token in text for token in banned):
            continue
        tree = ast.parse(text)
        docstrings = set()
        for node in ast.walk(tree):
            if isinstance(
                node, (ast.Module, ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)
            ):
                if node.body and isinstance(node.body[0], ast.Expr):
                    first = node.body[0].value
                    if isinstance(first, ast.Constant) and isinstance(first.value, str):
                        docstrings.add(id(first))
        for node in ast.walk(tree):
            if not (isinstance(node, ast.Constant) and isinstance(node.value, str)):
                continue
            if id(node) in docstrings:
                continue
            for token in banned:
                if token in node.value:
                    offenders.append(f"{path.name}:{node.lineno} {token!r}")
    assert not offenders, (
        "teardown estimates must come from cdc_teardown_estimate(), not a literal:\n  "
        + "\n  ".join(sorted(set(offenders)))
    )
