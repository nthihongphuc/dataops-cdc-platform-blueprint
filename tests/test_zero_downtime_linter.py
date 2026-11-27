"""Unit tests for the AST-based Zero-Downtime PostgreSQL DDL Linter."""

from __future__ import annotations

import json
from pathlib import Path

from src.linter.zero_downtime_linter import lint_paths, lint_sql_text, main

REPO_ROOT = Path(__file__).resolve().parent.parent
CHANGESETS_DIR = REPO_ROOT / "migrations" / "changesets"


def test_repo_migrations_pass_with_zero_violations() -> None:
    report = lint_paths([CHANGESETS_DIR])
    assert report.files_checked == 4
    assert report.passed, f"Unexpected findings: {report.findings}"


def test_zd001_detects_non_concurrent_create_and_drop_index() -> None:
    sql = """
    SET lock_timeout = '3s';
    CREATE INDEX idx_orders_status ON public.orders (status);
    DROP INDEX idx_orders_status;
    """
    findings = lint_sql_text(sql, "unsafe_idx.sql")
    rule_ids = [f.rule_id for f in findings]
    assert rule_ids == ["ZD001", "ZD001"]


def test_zd001_allows_concurrent_create_and_drop_index() -> None:
    sql = """
    SET lock_timeout = '3s';
    CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_orders_status ON public.orders (status);
    DROP INDEX CONCURRENTLY IF EXISTS idx_orders_status;
    """
    assert lint_sql_text(sql, "safe_idx.sql") == []


def test_zd002_detects_alter_column_type() -> None:
    sql = """
    SET lock_timeout = '3s';
    ALTER TABLE public.orders ALTER COLUMN status TYPE VARCHAR(64);
    """
    findings = lint_sql_text(sql, "unsafe_type.sql")
    assert [f.rule_id for f in findings] == ["ZD002"]


def test_zd003_detects_check_and_fk_constraints_without_not_valid() -> None:
    sql = """
    SET lock_timeout = '3s';
    ALTER TABLE public.orders ADD CONSTRAINT chk_amt CHECK (total_amount >= 0);
    ALTER TABLE public.orders ADD CONSTRAINT fk_cust FOREIGN KEY (customer_id) REFERENCES public.customers (customer_id);
    """
    findings = lint_sql_text(sql, "unsafe_constraints.sql")
    assert [f.rule_id for f in findings] == ["ZD003", "ZD003"]


def test_zd003_allows_not_valid_and_validate_constraint() -> None:
    sql = """
    SET lock_timeout = '3s';
    ALTER TABLE public.orders ADD CONSTRAINT chk_amt CHECK (total_amount >= 0) NOT VALID;
    ALTER TABLE public.orders VALIDATE CONSTRAINT chk_amt;
    """
    assert lint_sql_text(sql, "safe_constraints.sql") == []


def test_zd004_detects_drop_table_and_drop_column_without_approval() -> None:
    sql = """
    SET lock_timeout = '3s';
    ALTER TABLE public.orders DROP COLUMN legacy_ref;
    DROP TABLE public.legacy_archive;
    """
    findings = lint_sql_text(sql, "unsafe_drop.sql")
    assert [f.rule_id for f in findings] == ["ZD004", "ZD004"]


def test_zd004_allows_drop_with_explicit_lint_ignore() -> None:
    sql = """
    SET lock_timeout = '3s';
    -- lint-ignore: ZD004
    ALTER TABLE public.orders DROP COLUMN legacy_ref;
    -- lint-ignore: ZD004
    DROP TABLE public.legacy_archive;
    """
    assert lint_sql_text(sql, "approved_drop.sql") == []


def test_zd005_detects_set_not_null_without_not_valid_gate() -> None:
    sql = """
    SET lock_timeout = '3s';
    ALTER TABLE public.orders ALTER COLUMN status SET NOT NULL;
    """
    findings = lint_sql_text(sql, "unsafe_not_null.sql")
    assert [f.rule_id for f in findings] == ["ZD005"]


def test_zd005_allows_set_not_null_after_not_valid_check_gate() -> None:
    sql = """
    SET lock_timeout = '3s';
    ALTER TABLE public.orders ADD CONSTRAINT chk_status_nn CHECK (status IS NOT NULL) NOT VALID;
    ALTER TABLE public.orders VALIDATE CONSTRAINT chk_status_nn;
    ALTER TABLE public.orders ALTER COLUMN status SET NOT NULL;
    """
    assert lint_sql_text(sql, "safe_not_null.sql") == []


def test_zd006_detects_missing_lock_timeout_guardrail() -> None:
    sql = """
    CREATE INDEX CONCURRENTLY idx_orders_status ON public.orders (status);
    """
    findings = lint_sql_text(sql, "missing_lock_timeout.sql")
    assert [f.rule_id for f in findings] == ["ZD006"]


def test_cli_json_output_and_exit_codes(tmp_path: Path, capsys) -> None:
    rc_pass = main([str(CHANGESETS_DIR), "--format", "json"])
    assert rc_pass == 0
    payload_pass = json.loads(capsys.readouterr().out)
    assert payload_pass["passed"] is True
    assert payload_pass["finding_count"] == 0

    bad_file = tmp_path / "bad_migration.sql"
    bad_file.write_text("CREATE INDEX idx_bad ON public.orders (status);\n", encoding="utf-8")
    rc_fail = main([str(bad_file), "--format", "json"])
    assert rc_fail == 1
    payload_fail = json.loads(capsys.readouterr().out)
    assert payload_fail["passed"] is False
    rule_ids = {f["rule_id"] for f in payload_fail["findings"]}
    assert rule_ids == {"ZD001", "ZD006"}


def test_zd001_detects_unique_index_and_multi_drop_index_without_concurrently() -> None:
    sql = """
    SET lock_timeout = '3s';
    CREATE UNIQUE INDEX idx_cust_email ON public.customers (email);
    DROP INDEX idx_a, idx_b;
    CREATE UNIQUE INDEX CONCURRENTLY idx_cust_code ON public.customers (customer_code);
    DROP INDEX CONCURRENTLY idx_a, idx_b;
    """
    findings = lint_sql_text(sql, "unique_and_multi_drop.sql")
    assert [f.rule_id for f in findings] == ["ZD001", "ZD001"]


def test_multi_action_alter_table_detects_unsafe_clauses_alongside_safe_ones() -> None:
    sql = """
    SET lock_timeout = '3s';
    ALTER TABLE public.orders
        ADD COLUMN notes TEXT,
        ALTER COLUMN status TYPE VARCHAR(64);
    ALTER TABLE public.orders
        ADD CONSTRAINT chk_a CHECK (total_amount >= 0) NOT VALID,
        ADD CONSTRAINT chk_b CHECK (customer_id > 0);
    ALTER TABLE public.orders
        ADD COLUMN tag TEXT,
        DROP COLUMN legacy_code,
        ALTER COLUMN currency SET NOT NULL;
    """
    findings = lint_sql_text(sql, "multi_action_alter.sql")
    assert [f.rule_id for f in findings] == ["ZD002", "ZD003", "ZD004", "ZD005"]


def test_multi_action_alter_table_allows_all_not_valid_constraints() -> None:
    sql = """
    SET lock_timeout = '3s';
    ALTER TABLE public.orders
        ADD CONSTRAINT chk_a CHECK (total_amount >= 0) NOT VALID,
        ADD CONSTRAINT chk_b CHECK (customer_id > 0) NOT VALID;
    ALTER TABLE public.orders VALIDATE CONSTRAINT chk_a;
    ALTER TABLE public.orders VALIDATE CONSTRAINT chk_b;
    """
    assert lint_sql_text(sql, "multi_action_safe.sql") == []


def test_create_table_inline_constraints_and_validate_constraint_no_false_positives() -> None:
    sql = """
    SET lock_timeout = '3s';
    CREATE TABLE public.invoices (
        invoice_id BIGINT PRIMARY KEY,
        order_id BIGINT NOT NULL REFERENCES public.orders (order_id),
        amount NUMERIC(12, 2) NOT NULL CHECK (amount >= 0),
        CONSTRAINT chk_inv_positive CHECK (amount >= 0)
    );
    ALTER TABLE public.orders VALIDATE CONSTRAINT chk_orders_status_valid;
    ALTER TABLE public.orders DROP CONSTRAINT IF EXISTS chk_deprecated;
    """
    assert lint_sql_text(sql, "create_table_safe.sql") == []


def test_case_insensitivity_and_sql_comments_including_inline_block_comments() -> None:
    sql = """
    /* leading /* nested */ block comment */
    set lock_timeout = '3s';
    -- inline comment before lowercase DDL
    create/*no-space*/unique index idx_low on public.orders (status);
    drop/*comment*/index idx_low;
    alter table /* tbl */ public.orders add check (total_amount >= 0);
    alter table public.orders drop legacy_col;
    """
    findings = lint_sql_text(sql, "case_and_comments.sql")
    assert [f.rule_id for f in findings] == ["ZD001", "ZD001", "ZD003", "ZD004"]


def test_zd005_requires_validate_constraint_on_same_table() -> None:
    unvalidated_sql = """
    SET lock_timeout = '3s';
    ALTER TABLE public.orders ADD CONSTRAINT chk_status_nn CHECK (status IS NOT NULL) NOT VALID;
    ALTER TABLE public.orders ALTER COLUMN status SET NOT NULL;
    """
    assert [f.rule_id for f in lint_sql_text(unvalidated_sql, "unvalidated_nn.sql")] == ["ZD005"]

    wrong_table_sql = """
    SET lock_timeout = '3s';
    ALTER TABLE public.orders ADD CONSTRAINT chk_status_nn CHECK (status IS NOT NULL) NOT VALID;
    ALTER TABLE public.orders VALIDATE CONSTRAINT chk_status_nn;
    ALTER TABLE public.customers ALTER COLUMN status SET NOT NULL;
    """
    assert [f.rule_id for f in lint_sql_text(wrong_table_sql, "wrong_table_nn.sql")] == ["ZD005"]


def test_zd006_detects_late_or_zero_lock_timeout() -> None:
    late_sql = """
    CREATE INDEX CONCURRENTLY idx_late ON public.orders (status);
    SET lock_timeout = '3s';
    """
    assert [f.rule_id for f in lint_sql_text(late_sql, "late_timeout.sql")] == ["ZD006"]

    zero_sql = """
    SET lock_timeout = '0';
    CREATE INDEX CONCURRENTLY idx_zero ON public.orders (status);
    """
    assert [f.rule_id for f in lint_sql_text(zero_sql, "zero_timeout.sql")] == ["ZD006"]


def test_drop_column_name_extraction_and_not_is_null_variants() -> None:
    drop_sql = """
    SET lock_timeout = '3s';
    ALTER TABLE public.orders DROP COLUMN legacy_ref;
    """
    drop_findings = lint_sql_text(drop_sql, "drop_col_name.sql")
    assert len(drop_findings) == 1
    assert drop_findings[0].rule_id == "ZD004"
    assert "'legacy_ref'" in drop_findings[0].message

    not_is_null_sql = """
    SET lock_timeout = '3s';
    ALTER TABLE public.orders ADD CONSTRAINT chk_status_nn CHECK (NOT (status IS NULL)) NOT VALID;
    ALTER TABLE public.orders VALIDATE CONSTRAINT chk_status_nn;
    ALTER TABLE public.orders ALTER COLUMN status SET NOT NULL;
    """
    assert lint_sql_text(not_is_null_sql, "not_is_null_safe.sql") == []

    double_neg_sql = """
    SET lock_timeout = '3s';
    ALTER TABLE public.orders ADD CONSTRAINT chk_status_bad CHECK (NOT (status IS NOT NULL)) NOT VALID;
    ALTER TABLE public.orders VALIDATE CONSTRAINT chk_status_bad;
    ALTER TABLE public.orders ALTER COLUMN status SET NOT NULL;
    """
    assert [f.rule_id for f in lint_sql_text(double_neg_sql, "double_neg_unsafe.sql")] == ["ZD005"]


def test_zd007_detects_explicit_blocking_lock_table_modes() -> None:
    sql = """
    SET lock_timeout = '3s';
    LOCK TABLE public.orders IN ACCESS EXCLUSIVE MODE;
    LOCK TABLE public.orders IN EXCLUSIVE MODE;
    LOCK TABLE public.orders IN SHARE MODE;
    LOCK TABLE public.orders IN SHARE ROW EXCLUSIVE MODE;
    LOCK public.orders;
    LOCK TABLE public.orders IN ACCESS SHARE MODE;
    LOCK TABLE public.orders IN ROW EXCLUSIVE MODE;
    LOCK TABLE public.orders IN SHARE UPDATE EXCLUSIVE MODE;
    """
    findings = lint_sql_text(sql, "blocking_locks.sql")
    assert [f.rule_id for f in findings] == ["ZD007", "ZD007", "ZD007", "ZD007", "ZD007"]


def test_zd007_detects_volatile_add_column_defaults() -> None:
    sql = """
    SET lock_timeout = '3s';
    ALTER TABLE public.orders ADD COLUMN rand_score DOUBLE PRECISION DEFAULT random();
    ALTER TABLE public.orders ADD COLUMN ingested_ts TIMESTAMPTZ DEFAULT clock_timestamp();
    ALTER TABLE public.orders ADD COLUMN trace_id UUID DEFAULT gen_random_uuid();
    ALTER TABLE public.orders ADD COLUMN legacy_uuid UUID DEFAULT uuid_generate_v4();
    ALTER TABLE public.orders ADD COLUMN seq_num BIGINT DEFAULT nextval('public.orders_seq');
    ALTER TABLE public.orders ADD COLUMN token_hash TEXT DEFAULT md5(random()::text);
    ALTER TABLE public.orders
        ADD COLUMN safe_channel VARCHAR(32) DEFAULT 'web',
        ADD COLUMN ext_uuid UUID DEFAULT public.uuid_generate_v4();
    """
    findings = lint_sql_text(sql, "volatile_defaults.sql")
    assert [f.rule_id for f in findings] == [
        "ZD007",
        "ZD007",
        "ZD007",
        "ZD007",
        "ZD007",
        "ZD007",
        "ZD007",
    ]


def test_zd007_allows_safe_constant_null_and_stable_defaults() -> None:
    sql = """
    SET lock_timeout = '3s';
    ALTER TABLE public.orders ADD COLUMN IF NOT EXISTS sales_channel VARCHAR(32) DEFAULT 'web';
    ALTER TABLE public.orders ADD COLUMN promo_code VARCHAR(32) DEFAULT NULL;
    ALTER TABLE public.orders ADD COLUMN retry_count INTEGER DEFAULT 0;
    ALTER TABLE public.orders ADD COLUMN literal_hint TEXT DEFAULT 'random()';
    ALTER TABLE public.orders ADD COLUMN created_marker TIMESTAMPTZ DEFAULT NOW();
    ALTER TABLE public.orders ADD COLUMN tracking_id UUID;
    ALTER TABLE public.orders ALTER COLUMN tracking_id SET DEFAULT gen_random_uuid();
    """
    assert lint_sql_text(sql, "safe_add_columns.sql") == []


def test_zd007_allows_explicit_lint_ignore_override() -> None:
    sql = """
    SET lock_timeout = '3s';
    -- lint-ignore: ZD007
    LOCK TABLE public.orders IN ACCESS EXCLUSIVE MODE;
    -- lint-ignore: ZD007
    ALTER TABLE public.orders ADD COLUMN trace_id UUID DEFAULT gen_random_uuid();
    """
    assert lint_sql_text(sql, "approved_zd007.sql") == []



