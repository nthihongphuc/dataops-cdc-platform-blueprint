#!/usr/bin/env python3
"""Zero-Downtime PostgreSQL DDL Migration Linter.

Parses PostgreSQL migration files with ``sqlglot`` AST inspection and enforces
production-grade locking safety rules before CI/CD merges:

- ZD001: CREATE INDEX / CREATE UNIQUE INDEX or DROP INDEX without CONCURRENTLY
- ZD002: ALTER TABLE ... ALTER COLUMN ... TYPE (full table rewrite under ACCESS EXCLUSIVE)
- ZD003: ALTER TABLE ... ADD [CONSTRAINT ...] CHECK/FOREIGN KEY without NOT VALID
- ZD004: DROP TABLE or DROP [COLUMN] without explicit ``-- lint-ignore: ZD004`` approval
- ZD005: ALTER TABLE ... ALTER COLUMN ... SET NOT NULL without validated CHECK NOT NULL gate
- ZD006: DDL migration missing active positive ``SET lock_timeout`` guardrail before DDL
- ZD007: Explicit blocking ``LOCK TABLE`` or ``ALTER TABLE ... ADD COLUMN`` with volatile ``DEFAULT``
"""

from __future__ import annotations

import argparse
import json
import logging
import re
import sys
from dataclasses import asdict, dataclass, field
from pathlib import Path
from typing import Sequence

import sqlglot
from sqlglot import exp

# Silence noisy sqlglot warnings for Postgres extensions (REPLICA IDENTITY, PUBLICATION, etc.)
logging.getLogger("sqlglot").setLevel(logging.ERROR)

LINT_IGNORE_RE = re.compile(
    r"--\s*lint-ignore\s*:\s*([A-Za-z0-9_,\s]+)",
    re.IGNORECASE,
)
SET_LOCK_TIMEOUT_RE = re.compile(
    r"^\s*SET\s+(?:(?:LOCAL|SESSION)\s+)?lock_timeout\s*(?:=|TO)\s*(.+?)\s*$",
    re.IGNORECASE,
)
RESET_LOCK_TIMEOUT_RE = re.compile(
    r"^\s*RESET\s+(?:lock_timeout|ALL)\b",
    re.IGNORECASE,
)
ZERO_TIMEOUT_VALUE_RE = re.compile(
    r"^(?:0+(?:\.0+)?\s*(?:us|ms|s|min|h|d)?|default)$",
    re.IGNORECASE,
)
ALTER_TABLE_HEADER_RE = re.compile(
    r"^\s*ALTER\s+TABLE\s+(?:IF\s+EXISTS\s+)?(?:ONLY\s+)?"
    r'((?:"[^"]+"|[A-Za-z_][A-Za-z0-9_$]*)(?:\.(?:"[^"]+"|[A-Za-z_][A-Za-z0-9_$]*))?)'
    r"\s+(.+)$",
    re.IGNORECASE | re.DOTALL,
)
VALIDATE_CONSTRAINT_RE = re.compile(
    r'^\s*VALIDATE\s+CONSTRAINT\s+("[^"]+"|[A-Za-z_][A-Za-z0-9_$]*)\s*$',
    re.IGNORECASE,
)
UNNAMED_ADD_CHECK_RE = re.compile(
    r"^\s*ADD\s+CHECK\s*\(",
    re.IGNORECASE,
)
DROP_COLUMN_FALLBACK_RE = re.compile(
    r'\bDROP\s+(?:COLUMN\s+)?(?:IF\s+EXISTS\s+)?("[^"]+"|[A-Za-z_][A-Za-z0-9_$]*)',
    re.IGNORECASE,
)
NOT_NULL_CHECK_EXPR_RE = re.compile(
    r'^\s*("[^"]+"|[A-Za-z_][A-Za-z0-9_$]*)\s+IS\s+NOT\s+NULL\s*$',
    re.IGNORECASE,
)
NOT_IS_NULL_CHECK_EXPR_RE = re.compile(
    r'^\s*NOT(?:\s+|\s*\(\s*)("[^"]+"|[A-Za-z_][A-Za-z0-9_$]*)\s+IS\s+NULL\s*\)?\s*$',
    re.IGNORECASE,
)
CONSTRAINT_NAME_RE = re.compile(
    r'\bCONSTRAINT\s+("[^"]+"|[A-Za-z_][A-Za-z0-9_$]*)\b',
    re.IGNORECASE,
)
LOCK_TABLE_ANY_MODE_RE = re.compile(
    r"\bIN\s+([A-Z]+(?:\s+[A-Z]+)*)\s+MODE\b",
    re.IGNORECASE,
)
BLOCKING_LOCK_MODES = frozenset(
    {
        "ACCESS EXCLUSIVE",
        "EXCLUSIVE",
        "SHARE",
        "SHARE ROW EXCLUSIVE",
    }
)
VOLATILE_DEFAULT_FUNCTIONS = frozenset(
    {
        "random",
        "clock_timestamp",
        "timeofday",
        "gen_random_uuid",
        "uuid_generate_v1",
        "uuid_generate_v1mc",
        "uuid_generate_v4",
        "nextval",
        "currval",
        "lastval",
        "setval",
        "txid_current",
        "pg_current_xact_id",
    }
)
SERIAL_COLUMN_TYPES = frozenset(
    {
        "SERIAL",
        "BIGSERIAL",
        "SMALLSERIAL",
        "SERIAL2",
        "SERIAL4",
        "SERIAL8",
    }
)
DDL_COMMAND_PREFIXES = frozenset({"ALTER", "CREATE", "DROP", "TRUNCATE"})


@dataclass(frozen=True)
class LintFinding:
    """Single zero-downtime migration violation."""

    rule_id: str
    severity: str
    file_path: str
    line_number: int
    message: str
    remediation: str
    statement_excerpt: str = ""

    def to_dict(self) -> dict[str, object]:
        return asdict(self)


@dataclass
class LintReport:
    """Aggregated lint outcome across one or more SQL files."""

    files_checked: int = 0
    statements_checked: int = 0
    findings: list[LintFinding] = field(default_factory=list)

    @property
    def passed(self) -> bool:
        return len(self.findings) == 0

    def to_dict(self) -> dict[str, object]:
        return {
            "passed": self.passed,
            "files_checked": self.files_checked,
            "statements_checked": self.statements_checked,
            "finding_count": len(self.findings),
            "findings": [f.to_dict() for f in self.findings],
        }


@dataclass(frozen=True)
class _SqlStatementChunk:
    """Single SQL statement with start line number and associated ignore directives."""

    sql: str
    line_number: int
    ignored_rules: frozenset[str]


def _extract_ignore_rules(comment_text: str) -> set[str]:
    """Extract uppercase rule IDs from '-- lint-ignore: ZD004, ZD005' directives."""
    rules: set[str] = set()
    for match in LINT_IGNORE_RE.finditer(comment_text):
        raw_list = match.group(1)
        for token in re.split(r"[\s,]+", raw_list.strip()):
            cleaned = token.strip().upper()
            if cleaned.startswith("ZD") and len(cleaned) >= 5:
                rules.add(cleaned)
    return rules


def _split_sql_statements(sql_text: str) -> list[_SqlStatementChunk]:
    """Split PostgreSQL script into statements while tracking line numbers and comments."""
    chunks: list[_SqlStatementChunk] = []
    n = len(sql_text)
    i = 0
    line = 1

    buf: list[str] = []
    stmt_start_line: int | None = None
    pending_ignores: set[str] = set()
    stmt_ignores: set[str] = set()
    in_single_quote = False
    in_double_quote = False
    block_comment_depth = 0
    dollar_tag: str | None = None

    def flush_statement() -> None:
        nonlocal buf, stmt_start_line, stmt_ignores, pending_ignores
        raw_sql = "".join(buf).strip()
        if raw_sql:
            chunks.append(
                _SqlStatementChunk(
                    sql=raw_sql,
                    line_number=stmt_start_line or 1,
                    ignored_rules=frozenset(stmt_ignores | pending_ignores),
                )
            )
        buf = []
        stmt_start_line = None
        stmt_ignores = set()
        pending_ignores = set()

    while i < n:
        ch = sql_text[i]
        nxt = sql_text[i + 1] if i + 1 < n else ""

        if block_comment_depth > 0:
            if ch == "/" and nxt == "*":
                block_comment_depth += 1
                i += 2
                continue
            if ch == "*" and nxt == "/":
                block_comment_depth -= 1
                if block_comment_depth == 0 and stmt_start_line is not None:
                    buf.append(" ")
                i += 2
                continue
            if ch == "\n":
                line += 1
            i += 1
            continue

        if dollar_tag is not None:
            if sql_text.startswith(dollar_tag, i):
                buf.append(dollar_tag)
                i += len(dollar_tag)
                dollar_tag = None
                continue
            buf.append(ch)
            if ch == "\n":
                line += 1
            i += 1
            continue

        if in_single_quote:
            buf.append(ch)
            if ch == "'" and nxt == "'":
                buf.append(nxt)
                i += 2
                continue
            if ch == "'":
                in_single_quote = False
            elif ch == "\n":
                line += 1
            i += 1
            continue

        if in_double_quote:
            buf.append(ch)
            if ch == '"' and nxt == '"':
                buf.append(nxt)
                i += 2
                continue
            if ch == '"':
                in_double_quote = False
            elif ch == "\n":
                line += 1
            i += 1
            continue

        # Line comment: strip from statement SQL but inspect for lint-ignore directives
        if ch == "-" and nxt == "-":
            end = sql_text.find("\n", i)
            if end == -1:
                comment_line = sql_text[i:]
                i = n
            else:
                comment_line = sql_text[i:end]
                i = end + 1
                line += 1
            found_rules = _extract_ignore_rules(comment_line)
            if stmt_start_line is None:
                pending_ignores.update(found_rules)
            else:
                stmt_ignores.update(found_rules)
                buf.append("\n")
            continue

        # Block comment (PostgreSQL supports nested /* ... */ comments)
        if ch == "/" and nxt == "*":
            block_comment_depth = 1
            if stmt_start_line is not None:
                buf.append(" ")
            i += 2
            continue

        # Quoted strings / identifiers
        if ch == "'":
            if stmt_start_line is None:
                stmt_start_line = line
            in_single_quote = True
            buf.append(ch)
            i += 1
            continue

        if ch == '"':
            if stmt_start_line is None:
                stmt_start_line = line
            in_double_quote = True
            buf.append(ch)
            i += 1
            continue

        # Dollar-quoted string ($tag$...$tag$ or $$...$$)
        if ch == "$":
            tag_match = re.match(r"\$[A-Za-z0-9_]*\$", sql_text[i:])
            if tag_match:
                if stmt_start_line is None:
                    stmt_start_line = line
                dollar_tag = tag_match.group(0)
                buf.append(dollar_tag)
                i += len(dollar_tag)
                continue

        # Statement terminator
        if ch == ";":
            flush_statement()
            i += 1
            continue

        if ch == "\n":
            line += 1
            if stmt_start_line is not None:
                buf.append(ch)
            i += 1
            continue

        if not ch.isspace() and stmt_start_line is None:
            stmt_start_line = line
        if stmt_start_line is not None:
            buf.append(ch)
        i += 1

    flush_statement()
    return chunks


def _split_top_level_commas(text: str) -> list[str]:
    """Split SQL clause list on top-level commas outside parens and quotes."""
    parts: list[str] = []
    buf: list[str] = []
    depth = 0
    in_single = False
    in_double = False
    n = len(text)
    i = 0

    while i < n:
        ch = text[i]
        nxt = text[i + 1] if i + 1 < n else ""

        if in_single:
            buf.append(ch)
            if ch == "'" and nxt == "'":
                buf.append(nxt)
                i += 2
                continue
            if ch == "'":
                in_single = False
            i += 1
            continue

        if in_double:
            buf.append(ch)
            if ch == '"' and nxt == '"':
                buf.append(nxt)
                i += 2
                continue
            if ch == '"':
                in_double = False
            i += 1
            continue

        if ch == "'":
            in_single = True
            buf.append(ch)
        elif ch == '"':
            in_double = True
            buf.append(ch)
        elif ch == "(":
            depth += 1
            buf.append(ch)
        elif ch == ")":
            depth = max(0, depth - 1)
            buf.append(ch)
        elif ch == "," and depth == 0:
            part = "".join(buf).strip()
            if part:
                parts.append(part)
            buf = []
        else:
            buf.append(ch)
        i += 1

    tail = "".join(buf).strip()
    if tail:
        parts.append(tail)
    return parts


def _excerpt(sql: str, max_len: int = 110) -> str:
    compact = " ".join(sql.split())
    if len(compact) <= max_len:
        return compact
    return compact[: max_len - 3] + "..."


def _normalize_ident(raw: str) -> str:
    cleaned = raw.strip()
    if len(cleaned) >= 2 and cleaned[0] == '"' and cleaned[-1] == '"':
        cleaned = cleaned[1:-1].replace('""', '"')
    return cleaned.lower()


def _safe_expr_name(expr: exp.Expression | None, fallback: str = "<unknown>") -> str:
    """Safely extract identifier name from a sqlglot expression across versions."""
    if expr is None:
        return fallback
    name = getattr(expr, "name", None)
    if isinstance(name, str) and name.strip():
        return name.strip()
    if hasattr(expr, "sql"):
        rendered = expr.sql(dialect="postgres").strip()
        if rendered:
            return rendered
    text = str(expr).strip()
    return text or fallback


def _extract_drop_column_names(action: exp.Drop, raw_sql: str) -> list[str]:
    """Extract dropped column name(s) from exp.Drop across sqlglot 25-30+ AST layouts."""
    names: list[str] = []
    candidates: list[object] = []
    if action.this is not None:
        candidates.append(action.this)
    for key in ("tables", "expressions"):
        value = action.args.get(key)
        if isinstance(value, list):
            candidates.extend(value)
        elif value is not None:
            candidates.append(value)

    for item in candidates:
        if isinstance(item, exp.Expression):
            extracted = _safe_expr_name(item, fallback="")
            if extracted:
                names.append(extracted)
        elif isinstance(item, str) and item.strip():
            names.append(item.strip())

    if not names:
        source_sql = action.sql(dialect="postgres") or raw_sql
        match = DROP_COLUMN_FALLBACK_RE.search(source_sql)
        if match:
            names.append(_normalize_ident(match.group(1)))

    return names or ["<unknown>"]


def _normalize_table_key(table_ref: exp.Expression | str | None) -> str:
    if isinstance(table_ref, exp.Table):
        schema = _normalize_ident(table_ref.db) if table_ref.db else "public"
        name = _normalize_ident(_safe_expr_name(table_ref, fallback=""))
        return f"{schema}.{name}"
    raw = str(table_ref or "").strip()
    if not raw:
        return ""
    if "." in raw:
        schema_part, table_part = raw.split(".", 1)
        return f"{_normalize_ident(schema_part)}.{_normalize_ident(table_part)}"
    return f"public.{_normalize_ident(raw)}"


def _inspect_lock_timeout_stmt(raw_sql: str) -> tuple[bool, bool]:
    """Return (is_lock_timeout_stmt, is_active_positive_guardrail)."""
    if RESET_LOCK_TIMEOUT_RE.match(raw_sql):
        return True, False
    match = SET_LOCK_TIMEOUT_RE.match(raw_sql)
    if not match:
        return False, False
    val = match.group(1).strip().strip("'").strip('"').strip()
    if not val or ZERO_TIMEOUT_VALUE_RE.match(val):
        return True, False
    return True, True


def _is_ddl_node(node: exp.Expression) -> bool:
    if isinstance(node, (exp.Create, exp.Alter, exp.Drop)):
        return True
    if isinstance(node, exp.Command):
        cmd_word = str(node.this or "").strip().upper()
        return cmd_word in DDL_COMMAND_PREFIXES
    return False


def _unwrap_parens(expr: exp.Expression | None) -> exp.Expression | None:
    cur = expr
    while isinstance(cur, exp.Paren):
        cur = cur.this
    return cur


def _strip_outer_parens(text: str) -> str:
    """Strip redundant balanced outer parentheses from a SQL predicate string."""
    cur = text.strip()
    while cur.startswith("(") and cur.endswith(")"):
        depth = 0
        balanced = True
        for idx, ch in enumerate(cur):
            if ch == "(":
                depth += 1
            elif ch == ")":
                depth -= 1
                if depth == 0 and idx < len(cur) - 1:
                    balanced = False
                    break
        if not balanced or depth != 0:
            break
        cur = cur[1:-1].strip()
    return cur


def _is_not_valid(node: exp.Alter, action: exp.Expression | None = None) -> bool:
    """Check NOT VALID flag on Alter or AddConstraint/Constraint across sqlglot versions."""
    if bool(node.args.get("not_valid")):
        return True
    if action is not None:
        if bool(action.args.get("not_valid")):
            return True
        if any(bool(expr.args.get("not_valid")) for expr in action.find_all(exp.Constraint)):
            return True
    return False


def _extract_not_null_column_from_check(check: exp.CheckColumnConstraint) -> str | None:
    """Extract normalized column name from CHECK (col IS NOT NULL) across sqlglot 25-30+ ASTs."""
    cond = _unwrap_parens(check.this)

    # sqlglot 30.13+: `col IS NOT NULL` parses as Is(this=Column, expression=Null, negate=True)
    if (
        isinstance(cond, exp.Is)
        and bool(cond.args.get("negate"))
        and isinstance(cond.expression, exp.Null)
        and isinstance(cond.this, (exp.Column, exp.Identifier))
    ):
        col_name = _safe_expr_name(cond.this, fallback="")
        return _normalize_ident(col_name) if col_name else None

    # sqlglot 25-30.12 (and `NOT (col IS NULL)` across all versions):
    # Not(this=Is(this=Column, expression=Null, negate=False))
    if isinstance(cond, exp.Not):
        inner = _unwrap_parens(cond.this)
        if (
            isinstance(inner, exp.Is)
            and not bool(inner.args.get("negate"))
            and isinstance(inner.expression, exp.Null)
            and isinstance(inner.this, (exp.Column, exp.Identifier))
        ):
            col_name = _safe_expr_name(inner.this, fallback="")
            return _normalize_ident(col_name) if col_name else None

    # Regex fallback on rendered CHECK condition for forward compatibility across sqlglot versions
    inner_sql = check.this.sql(dialect="postgres") if check.this is not None else ""
    if not inner_sql:
        raw_check = check.sql(dialect="postgres").strip()
        inner_sql = re.sub(r"^CHECK\b", "", raw_check, count=1, flags=re.IGNORECASE).strip()
    inner_sql = _strip_outer_parens(inner_sql)
    for pattern in (NOT_NULL_CHECK_EXPR_RE, NOT_IS_NULL_CHECK_EXPR_RE):
        match = pattern.match(inner_sql)
        if match:
            return _normalize_ident(match.group(1))
    return None


def _extract_not_null_check_info(node: exp.Alter) -> list[tuple[str | None, str]]:
    """Extract (constraint_name, column_name) pairs from CHECK (col IS NOT NULL) NOT VALID."""
    pairs: list[tuple[str | None, str]] = []
    for action in node.args.get("actions") or []:
        if not isinstance(action, exp.AddConstraint):
            continue
        if not _is_not_valid(node, action):
            continue

        constraints = [c for c in action.expressions if isinstance(c, exp.Constraint)]
        if constraints:
            for c_expr in constraints:
                raw_cname = _safe_expr_name(c_expr.this, fallback="") if c_expr.this is not None else ""
                constraint_name = _normalize_ident(raw_cname) if raw_cname else None
                for check in c_expr.find_all(exp.CheckColumnConstraint):
                    col_name = _extract_not_null_column_from_check(check)
                    if col_name:
                        pairs.append((constraint_name, col_name))
        else:
            cname_match = CONSTRAINT_NAME_RE.search(action.sql(dialect="postgres"))
            constraint_name = _normalize_ident(cname_match.group(1)) if cname_match else None
            for check in action.find_all(exp.CheckColumnConstraint):
                col_name = _extract_not_null_column_from_check(check)
                if col_name:
                    pairs.append((constraint_name, col_name))
    return pairs


def _detect_blocking_lock_mode(lock_sql: str) -> str | None:
    """Return normalized blocking lock mode for LOCK [TABLE] statements, or None if non-blocking."""
    mode_match = LOCK_TABLE_ANY_MODE_RE.search(lock_sql)
    if mode_match is None:
        # PostgreSQL LOCK [TABLE] without an explicit IN ... MODE defaults to ACCESS EXCLUSIVE.
        return "ACCESS EXCLUSIVE (default)"
    mode = " ".join(mode_match.group(1).upper().split())
    if mode in BLOCKING_LOCK_MODES:
        return mode
    return None


def _detect_volatile_default(action: exp.ColumnDef) -> str | None:
    """Detect volatile DEFAULT expressions (or SERIAL types) on ALTER TABLE ... ADD COLUMN.

    In PostgreSQL 11+, ADD COLUMN with a constant/immutable/stable DEFAULT is metadata-only
    (pg_attribute.attmissingval), whereas a volatile DEFAULT forces a full table rewrite
    under an ACCESS EXCLUSIVE lock.
    """
    if action.kind is not None:
        kind_sql = action.kind.sql(dialect="postgres").strip().upper()
        if kind_sql in SERIAL_COLUMN_TYPES:
            return f"{kind_sql} (implicit nextval())"

    for default_constraint in action.find_all(exp.DefaultColumnConstraint):
        default_expr = default_constraint.this
        if default_expr is None:
            continue
        for sub in default_expr.walk():
            if isinstance(sub, exp.Rand):
                return "random()"
            if isinstance(sub, exp.Uuid):
                return "gen_random_uuid()"
            if isinstance(sub, exp.Anonymous):
                fn_name = _normalize_ident(str(sub.this or ""))
                if fn_name in VOLATILE_DEFAULT_FUNCTIONS:
                    return f"{fn_name}()"
            elif isinstance(sub, exp.Func):
                fn_name = _normalize_ident(sub.sql_name())
                if fn_name in VOLATILE_DEFAULT_FUNCTIONS:
                    return f"{fn_name}()"
    return None


def _inspect_alter_table_node(
    node: exp.Alter,
    chunk: _SqlStatementChunk,
    file_path: str,
    pending_not_null_checks: dict[tuple[str, str], set[str]],
    validated_not_null_cols: set[tuple[str, str]],
    findings: list[LintFinding],
) -> None:
    """Inspect a parsed sqlglot Alter(kind='TABLE') AST node."""
    table_key = _normalize_table_key(node.this)

    for constraint_name, col_name in _extract_not_null_check_info(node):
        if constraint_name:
            pending_not_null_checks.setdefault((table_key, constraint_name), set()).add(col_name)

    for action in node.args.get("actions") or []:
        # ZD002: ALTER COLUMN ... TYPE
        if isinstance(action, exp.AlterColumn) and action.args.get("dtype") is not None:
            if "ZD002" not in chunk.ignored_rules:
                col_label = _safe_expr_name(action.this)
                findings.append(
                    LintFinding(
                        rule_id="ZD002",
                        severity="ERROR",
                        file_path=file_path,
                        line_number=chunk.line_number,
                        message=(
                            f"ALTER COLUMN '{col_label}' TYPE can trigger a full "
                            "table rewrite under ACCESS EXCLUSIVE lock."
                        ),
                        remediation=(
                            "Use expand-and-contract: add a new column, dual-write/backfill, "
                            "cut over reads, then deprecate the old column."
                        ),
                        statement_excerpt=_excerpt(chunk.sql),
                    )
                )

        # ZD005: ALTER COLUMN ... SET NOT NULL
        if isinstance(action, exp.AlterColumn) and action.args.get("allow_null") is False:
            col_label = _safe_expr_name(action.this)
            col_name = _normalize_ident(col_label)
            if (table_key, col_name) not in validated_not_null_cols and "ZD005" not in chunk.ignored_rules:
                findings.append(
                    LintFinding(
                        rule_id="ZD005",
                        severity="ERROR",
                        file_path=file_path,
                        line_number=chunk.line_number,
                        message=(
                            f"ALTER COLUMN '{col_label}' SET NOT NULL scans the "
                            "entire table under ACCESS EXCLUSIVE lock."
                        ),
                        remediation=(
                            "First add 'CHECK (<col> IS NOT NULL) NOT VALID', run "
                            "'VALIDATE CONSTRAINT', then SET NOT NULL (PG 12+)."
                        ),
                        statement_excerpt=_excerpt(chunk.sql),
                    )
                )

        # ZD003: ADD [CONSTRAINT ...] CHECK / FOREIGN KEY without NOT VALID
        if isinstance(action, exp.AddConstraint):
            has_check = any(action.find_all(exp.CheckColumnConstraint))
            has_fk = any(action.find_all(exp.ForeignKey))
            if (has_check or has_fk) and not _is_not_valid(node, action) and "ZD003" not in chunk.ignored_rules:
                kind_label = "CHECK" if has_check else "FOREIGN KEY"
                findings.append(
                    LintFinding(
                        rule_id="ZD003",
                        severity="ERROR",
                        file_path=file_path,
                        line_number=chunk.line_number,
                        message=(
                            f"ADD CONSTRAINT ({kind_label}) without NOT VALID performs "
                            "a blocking full-table validation scan."
                        ),
                        remediation=(
                            "Append 'NOT VALID' to ADD CONSTRAINT, followed by a separate "
                            "'ALTER TABLE ... VALIDATE CONSTRAINT ...' statement."
                        ),
                        statement_excerpt=_excerpt(chunk.sql),
                    )
                )

        # ZD004: ALTER TABLE ... DROP COLUMN without approval
        if isinstance(action, exp.Drop) and str(action.args.get("kind") or "").upper() == "COLUMN":
            if "ZD004" not in chunk.ignored_rules:
                dropped_cols = ", ".join(_extract_drop_column_names(action, chunk.sql))
                findings.append(
                    LintFinding(
                        rule_id="ZD004",
                        severity="ERROR",
                        file_path=file_path,
                        line_number=chunk.line_number,
                        message=(
                            f"DROP COLUMN '{dropped_cols}' breaks active queries "
                            "and CDC consumers without deprecation approval."
                        ),
                        remediation=(
                            "Remove application/CDC references first and annotate with "
                            "'-- lint-ignore: ZD004'."
                        ),
                        statement_excerpt=_excerpt(chunk.sql),
                    )
                )

        # ZD007: ALTER TABLE ... ADD COLUMN ... DEFAULT <volatile_expr>
        if isinstance(action, exp.ColumnDef):
            volatile_expr = _detect_volatile_default(action)
            if volatile_expr is not None and "ZD007" not in chunk.ignored_rules:
                col_label = _safe_expr_name(action.this)
                findings.append(
                    LintFinding(
                        rule_id="ZD007",
                        severity="ERROR",
                        file_path=file_path,
                        line_number=chunk.line_number,
                        message=(
                            f"ADD COLUMN '{col_label}' with volatile DEFAULT '{volatile_expr}' "
                            "triggers a full table rewrite under ACCESS EXCLUSIVE lock (even in PG 11+)."
                        ),
                        remediation=(
                            "Add the column nullable without a volatile default, then set the default "
                            "via 'ALTER COLUMN ... SET DEFAULT', backfill in batches, or annotate with "
                            "'-- lint-ignore: ZD007' if explicitly approved."
                        ),
                        statement_excerpt=_excerpt(chunk.sql),
                    )
                )

        # PostgreSQL shorthand: ALTER TABLE tbl DROP [IF EXISTS] col_name (without COLUMN keyword)
        if isinstance(action, exp.Command) and str(action.this or "").strip().upper() == "DROP":
            drop_expr = str(action.expression or "").strip()
            if drop_expr and not re.match(r"^CONSTRAINT\b", drop_expr, re.IGNORECASE):
                col_token = re.sub(r"^IF\s+EXISTS\s+", "", drop_expr, flags=re.IGNORECASE).split()[0]
                if "ZD004" not in chunk.ignored_rules:
                    findings.append(
                        LintFinding(
                            rule_id="ZD004",
                            severity="ERROR",
                            file_path=file_path,
                            line_number=chunk.line_number,
                            message=(
                                f"DROP COLUMN '{col_token}' breaks active queries "
                                "and CDC consumers without deprecation approval."
                            ),
                            remediation=(
                                "Remove application/CDC references first and annotate with "
                                "'-- lint-ignore: ZD004'."
                            ),
                            statement_excerpt=_excerpt(chunk.sql),
                        )
                    )


def _inspect_alter_table_command_fallback(
    chunk: _SqlStatementChunk,
    file_path: str,
    pending_not_null_checks: dict[tuple[str, str], set[str]],
    validated_not_null_cols: set[tuple[str, str]],
    findings: list[LintFinding],
) -> None:
    """Decompose multi-action or PG-specific ALTER TABLE statements into AST-parsed clauses."""
    header_match = ALTER_TABLE_HEADER_RE.match(chunk.sql)
    if not header_match:
        return
    raw_table = header_match.group(1).strip()
    actions_body = header_match.group(2).strip()
    table_key = _normalize_table_key(raw_table)

    for clause in _split_top_level_commas(actions_body):
        # Safe non-blocking VALIDATE CONSTRAINT promotes pending CHECK (col IS NOT NULL) gates
        val_match = VALIDATE_CONSTRAINT_RE.match(clause)
        if val_match:
            constraint_name = _normalize_ident(val_match.group(1))
            guarded_cols = pending_not_null_checks.pop((table_key, constraint_name), set())
            for col in guarded_cols:
                validated_not_null_cols.add((table_key, col))
            continue

        # Normalize unnamed 'ADD CHECK (...)' so sqlglot builds full AddConstraint AST
        normalized_clause = UNNAMED_ADD_CHECK_RE.sub(
            "ADD CONSTRAINT __unnamed_check CHECK (",
            clause,
            count=1,
        )
        synthetic_sql = f"ALTER TABLE {raw_table} {normalized_clause}"
        try:
            sub_nodes = sqlglot.parse(synthetic_sql, read="postgres")
        except sqlglot.errors.ParseError:
            continue

        for sub_node in sub_nodes:
            if isinstance(sub_node, exp.Alter) and str(sub_node.args.get("kind") or "").upper() == "TABLE":
                _inspect_alter_table_node(
                    sub_node,
                    chunk,
                    file_path,
                    pending_not_null_checks,
                    validated_not_null_cols,
                    findings,
                )


def lint_sql_text(sql_text: str, file_path: str = "<memory>") -> list[LintFinding]:
    """Lint a single PostgreSQL migration script and return all violations."""
    findings: list[LintFinding] = []
    chunks = _split_sql_statements(sql_text)

    lock_timeout_active = False
    first_unprotected_ddl: tuple[int, str, frozenset[str]] | None = None
    pending_not_null_checks: dict[tuple[str, str], set[str]] = {}
    validated_not_null_cols: set[tuple[str, str]] = set()

    for chunk in chunks:
        is_lt_stmt, is_lt_safe = _inspect_lock_timeout_stmt(chunk.sql)
        if is_lt_stmt:
            lock_timeout_active = is_lt_safe
            continue

        try:
            parsed_nodes = sqlglot.parse(chunk.sql, read="postgres")
        except sqlglot.errors.ParseError:
            parts = chunk.sql.split(None, 1)
            parsed_nodes = [
                exp.Command(
                    this=parts[0].upper(),
                    expression=parts[1] if len(parts) > 1 else "",
                )
            ]

        for node in parsed_nodes:
            if node is None:
                continue

            if _is_ddl_node(node) and not lock_timeout_active and first_unprotected_ddl is None:
                first_unprotected_ddl = (chunk.line_number, chunk.sql, chunk.ignored_rules)

            # Rule ZD001: CREATE [UNIQUE] INDEX / DROP INDEX without CONCURRENTLY
            if isinstance(node, exp.Create) and str(node.args.get("kind") or "").upper() == "INDEX":
                if not node.args.get("concurrently") and "ZD001" not in chunk.ignored_rules:
                    idx_label = "CREATE UNIQUE INDEX" if node.args.get("unique") else "CREATE INDEX"
                    findings.append(
                        LintFinding(
                            rule_id="ZD001",
                            severity="ERROR",
                            file_path=file_path,
                            line_number=chunk.line_number,
                            message=f"{idx_label} without CONCURRENTLY blocks concurrent writes.",
                            remediation="Use 'CREATE [UNIQUE] INDEX CONCURRENTLY' with Liquibase runInTransaction:false.",
                            statement_excerpt=_excerpt(chunk.sql),
                        )
                    )

            if isinstance(node, exp.Drop) and str(node.args.get("kind") or "").upper() == "INDEX":
                if not node.args.get("concurrently") and "ZD001" not in chunk.ignored_rules:
                    findings.append(
                        LintFinding(
                            rule_id="ZD001",
                            severity="ERROR",
                            file_path=file_path,
                            line_number=chunk.line_number,
                            message="DROP INDEX without CONCURRENTLY acquires ACCESS EXCLUSIVE lock.",
                            remediation="Use 'DROP INDEX CONCURRENTLY' with Liquibase runInTransaction:false.",
                            statement_excerpt=_excerpt(chunk.sql),
                        )
                    )

            # Rule ZD004: DROP TABLE without deprecation approval
            if isinstance(node, exp.Drop) and str(node.args.get("kind") or "").upper() == "TABLE":
                if "ZD004" not in chunk.ignored_rules:
                    findings.append(
                        LintFinding(
                            rule_id="ZD004",
                            severity="ERROR",
                            file_path=file_path,
                            line_number=chunk.line_number,
                            message="DROP TABLE requires explicit deprecation approval.",
                            remediation="Confirm zero active readers/CDC consumers and annotate with '-- lint-ignore: ZD004'.",
                            statement_excerpt=_excerpt(chunk.sql),
                        )
                    )

            # Command fallback for multi-target DROP INDEX / DROP TABLE (e.g. DROP INDEX a, b;)
            if isinstance(node, exp.Command) and str(node.this or "").strip().upper() == "DROP":
                drop_body = str(node.expression or "").strip()
                if re.match(r"^INDEX\b", drop_body, re.IGNORECASE):
                    if not re.match(r"^INDEX\s+CONCURRENTLY\b", drop_body, re.IGNORECASE):
                        if "ZD001" not in chunk.ignored_rules:
                            findings.append(
                                LintFinding(
                                    rule_id="ZD001",
                                    severity="ERROR",
                                    file_path=file_path,
                                    line_number=chunk.line_number,
                                    message="DROP INDEX without CONCURRENTLY acquires ACCESS EXCLUSIVE lock.",
                                    remediation="Use 'DROP INDEX CONCURRENTLY' with Liquibase runInTransaction:false.",
                                    statement_excerpt=_excerpt(chunk.sql),
                                )
                            )
                elif re.match(r"^TABLE\b", drop_body, re.IGNORECASE):
                    if "ZD004" not in chunk.ignored_rules:
                        findings.append(
                            LintFinding(
                                rule_id="ZD004",
                                severity="ERROR",
                                file_path=file_path,
                                line_number=chunk.line_number,
                                message="DROP TABLE requires explicit deprecation approval.",
                                remediation="Confirm zero active readers/CDC consumers and annotate with '-- lint-ignore: ZD004'.",
                                statement_excerpt=_excerpt(chunk.sql),
                            )
                        )

            # Rule ZD007: Explicit blocking LOCK [TABLE] statements
            if (
                (isinstance(node, exp.Command) and str(node.this or "").strip().upper() == "LOCK")
                or bool(re.match(r"^\s*LOCK\b", chunk.sql, re.IGNORECASE))
            ):
                blocking_mode = _detect_blocking_lock_mode(chunk.sql)
                if blocking_mode is not None and "ZD007" not in chunk.ignored_rules:
                    findings.append(
                        LintFinding(
                            rule_id="ZD007",
                            severity="ERROR",
                            file_path=file_path,
                            line_number=chunk.line_number,
                            message=(
                                f"Explicit LOCK TABLE in {blocking_mode} MODE blocks concurrent "
                                "production traffic and causes lock-queue pileups."
                            ),
                            remediation=(
                                "Remove explicit blocking LOCK TABLE statements (use lock_timeout + "
                                "non-blocking expand/contract DDL) or annotate with '-- lint-ignore: ZD007'."
                            ),
                            statement_excerpt=_excerpt(chunk.sql),
                        )
                    )

            # ALTER TABLE rules (ZD002, ZD003, ZD004, ZD005, ZD007) — parsed AST path
            if isinstance(node, exp.Alter) and str(node.args.get("kind") or "").upper() == "TABLE":
                _inspect_alter_table_node(
                    node,
                    chunk,
                    file_path,
                    pending_not_null_checks,
                    validated_not_null_cols,
                    findings,
                )

            # ALTER TABLE fallback path (multi-action ALTER TABLE, VALIDATE CONSTRAINT, unnamed ADD CHECK)
            if isinstance(node, exp.Command) and str(node.this or "").strip().upper() == "ALTER":
                _inspect_alter_table_command_fallback(
                    chunk,
                    file_path,
                    pending_not_null_checks,
                    validated_not_null_cols,
                    findings,
                )

    # Rule ZD006: DDL migration missing active positive SET lock_timeout guardrail
    if first_unprotected_ddl is not None:
        ddl_line, ddl_sql, ddl_ignores = first_unprotected_ddl
        if "ZD006" not in ddl_ignores:
            findings.append(
                LintFinding(
                    rule_id="ZD006",
                    severity="ERROR",
                    file_path=file_path,
                    line_number=ddl_line,
                    message="DDL migration is missing a positive 'SET lock_timeout' guardrail before DDL.",
                    remediation="Add \"SET lock_timeout = '3s';\" before executing DDL statements.",
                    statement_excerpt=_excerpt(ddl_sql),
                )
            )

    return findings


def _discover_sql_files(paths: Sequence[Path]) -> list[Path]:
    discovered: list[Path] = []
    for raw_path in paths:
        if not raw_path.exists():
            raise FileNotFoundError(f"Path not found: {raw_path}")
        if raw_path.is_file():
            discovered.append(raw_path)
        else:
            discovered.extend(sorted(raw_path.rglob("*.sql")))
    return discovered


def lint_paths(paths: Sequence[Path]) -> LintReport:
    """Lint one or more SQL files or directories recursively."""
    sql_files = _discover_sql_files(paths)
    report = LintReport()
    for sql_file in sql_files:
        text = sql_file.read_text(encoding="utf-8")
        chunks = _split_sql_statements(text)
        report.files_checked += 1
        report.statements_checked += len(chunks)
        report.findings.extend(lint_sql_text(text, file_path=sql_file.as_posix()))
    return report


def format_text_report(report: LintReport) -> str:
    lines = [
        "Zero-Downtime PostgreSQL DDL Linter",
        f"Files checked: {report.files_checked} | Statements: {report.statements_checked} | Findings: {len(report.findings)}",
    ]
    if report.passed:
        lines.append("STATUS: PASS (0 locking safety violations detected)")
        return "\n".join(lines)

    lines.append("STATUS: FAIL (unsafe DDL detected — fix violations before merge)")
    lines.append("-" * 78)
    for idx, finding in enumerate(report.findings, start=1):
        lines.append(
            f"[{idx}] {finding.rule_id} ({finding.severity}) -> {finding.file_path}:{finding.line_number}"
        )
        lines.append(f"    Issue      : {finding.message}")
        lines.append(f"    Remediation: {finding.remediation}")
        if finding.statement_excerpt:
            lines.append(f"    Statement  : {finding.statement_excerpt}")
    return "\n".join(lines)


def build_arg_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="zero_downtime_linter",
        description="AST-based PostgreSQL zero-downtime DDL migration linter.",
    )
    parser.add_argument(
        "paths",
        nargs="+",
        type=Path,
        help="SQL migration files or directories to lint.",
    )
    parser.add_argument(
        "--format",
        choices=("text", "json"),
        default="text",
        help="Output format (default: text).",
    )
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    parser = build_arg_parser()
    args = parser.parse_args(argv)
    try:
        report = lint_paths(args.paths)
    except OSError as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 2

    if args.format == "json":
        print(json.dumps(report.to_dict(), indent=2))
    else:
        print(format_text_report(report))

    return 0 if report.passed else 1


if __name__ == "__main__":
    raise SystemExit(main())
