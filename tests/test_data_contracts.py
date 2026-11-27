"""Unit tests for Declarative YAML Data Contracts & Offline Reconciliation."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from pathlib import Path

from src.contracts.validator import (
    ClickHouseHttpClient,
    clickhouse_type_matches,
    load_contract,
    main,
    validate_contract_definition,
    validate_contract_live,
    validate_contract_offline,
)

REPO_ROOT = Path(__file__).resolve().parent.parent
CONTRACTS_DIR = REPO_ROOT / "contracts"


def _sample_orders(ts: datetime) -> list[dict[str, object]]:
    iso_ts = ts.isoformat()
    return [
        {
            "order_id": 1001,
            "customer_id": 1,
            "status": "DELIVERED",
            "currency": "USD",
            "total_amount": 957.00,
            "order_ts": iso_ts,
            "last_ingested_at": iso_ts,
        },
        {
            "order_id": 1002,
            "customer_id": 2,
            "status": "PAID",
            "currency": "USD",
            "total_amount": 249.95,
            "order_ts": iso_ts,
            "last_ingested_at": iso_ts,
        },
    ]


def test_repo_yaml_contracts_have_valid_definitions() -> None:
    for path in sorted(CONTRACTS_DIR.glob("*.yaml")):
        doc = load_contract(path)
        checks = validate_contract_definition(doc)
        assert all(c.passed for c in checks), f"{path.name} failed schema check: {checks}"


def test_orders_contract_offline_pass() -> None:
    now = datetime(2026, 11, 27, 12, 0, 0, tzinfo=timezone.utc)
    contract = load_contract(CONTRACTS_DIR / "orders_contract.yaml")
    rows = _sample_orders(now - timedelta(seconds=30))

    report = validate_contract_offline(contract, olap_rows=rows, oltp_rows=rows, now_utc=now)
    assert report.passed, f"Expected pass, failed checks: {[c for c in report.checks if not c.passed]}"


def test_orders_contract_offline_detects_stale_freshness_sla() -> None:
    now = datetime(2026, 11, 27, 12, 0, 0, tzinfo=timezone.utc)
    contract = load_contract(CONTRACTS_DIR / "orders_contract.yaml")
    stale_rows = _sample_orders(now - timedelta(hours=3))

    report = validate_contract_offline(contract, olap_rows=stale_rows, oltp_rows=stale_rows, now_utc=now)
    assert not report.passed
    failed_names = {c.name for c in report.checks if not c.passed}
    assert "freshness_sla" in failed_names


def test_orders_contract_offline_detects_row_and_gmv_drift() -> None:
    now = datetime(2026, 11, 27, 12, 0, 0, tzinfo=timezone.utc)
    contract = load_contract(CONTRACTS_DIR / "orders_contract.yaml")
    oltp_rows = _sample_orders(now - timedelta(seconds=10))
    olap_rows = [oltp_rows[0]]  # Missing second row -> row count & GMV drift

    report = validate_contract_offline(contract, olap_rows=olap_rows, oltp_rows=oltp_rows, now_utc=now)
    assert not report.passed
    failed_names = {c.name for c in report.checks if not c.passed}
    assert "oltp_olap_row_count_parity" in failed_names
    assert "metric_parity:gross_merchandise_value" in failed_names


def test_orders_contract_offline_detects_duplicate_pk_and_invalid_status() -> None:
    now = datetime(2026, 11, 27, 12, 0, 0, tzinfo=timezone.utc)
    contract = load_contract(CONTRACTS_DIR / "orders_contract.yaml")
    rows = _sample_orders(now - timedelta(seconds=5))
    rows[1]["order_id"] = 1001  # Duplicate primary key
    rows[1]["status"] = "UNKNOWN_STATE"  # Violates allowed_values

    report = validate_contract_offline(contract, olap_rows=rows, oltp_rows=rows, now_utc=now)
    assert not report.passed
    failed_names = {c.name for c in report.checks if not c.passed}
    assert "primary_key_uniqueness" in failed_names
    assert "unique:order_id" in failed_names
    assert "allowed_values:status" in failed_names


def test_contracts_cli_offline_mode_passes() -> None:
    rc = main(["--contract-dir", str(CONTRACTS_DIR), "--mode", "offline", "--format", "json"])
    assert rc == 0


def test_clickhouse_type_matches_handles_wrappers_and_mismatches() -> None:
    assert clickhouse_type_matches("Int64", "Int64")
    assert clickhouse_type_matches("LowCardinality(String)", "String")
    assert clickhouse_type_matches("Nullable(DateTime64(6, 'UTC'))", "DateTime64")
    assert clickhouse_type_matches("Decimal(12, 2)", "Decimal")
    assert clickhouse_type_matches("Decimal64(2)", "Decimal")
    assert not clickhouse_type_matches("String", "Int64")
    assert not clickhouse_type_matches("Float64", "Decimal")
    assert not clickhouse_type_matches("DateTime('UTC')", "DateTime64")


def test_clickhouse_http_client_auth_headers() -> None:
    c_with_pwd = ClickHouseHttpClient("http://127.0.0.1:28123", "analytics", "CHANGE_ME_UNIT_TEST_PWD")
    assert c_with_pwd._auth_headers() == {
        "X-ClickHouse-User": "analytics",
        "X-ClickHouse-Key": "CHANGE_ME_UNIT_TEST_PWD",
    }
    c_no_pwd = ClickHouseHttpClient("http://127.0.0.1:28123", "default", "")
    assert c_no_pwd._auth_headers() == {"X-ClickHouse-User": "default"}


def test_validate_contract_live_detects_column_type_mismatch() -> None:
    contract = load_contract(CONTRACTS_DIR / "orders_contract.yaml")

    class FakeCursor:
        def __init__(self) -> None:
            self._result = (2,)

        def __enter__(self):
            return self

        def __exit__(self, *args):
            return False

        def execute(self, sql: str) -> None:
            if "SUM(" in sql.upper():
                self._result = (1206.95,)
            else:
                self._result = (2,)

        def fetchone(self):
            return self._result

    class FakePgConn:
        def cursor(self):
            return FakeCursor()

    class FakeChClient:
        def query_json_rows(self, sql: str):
            if "system.columns" in sql:
                return [
                    {"name": "order_id", "type": "Int64"},
                    {"name": "customer_id", "type": "Int64"},
                    {"name": "status", "type": "LowCardinality(String)"},
                    {"name": "currency", "type": "LowCardinality(String)"},
                    {"name": "total_amount", "type": "Float64"},  # Type mismatch (expected Decimal)
                    {"name": "order_ts", "type": "DateTime64(6, 'UTC')"},
                    {"name": "last_ingested_at", "type": "DateTime64(3, 'UTC')"},
                ]
            if "dateDiff" in sql:
                return [{"row_cnt": 2, "lag_sec": 3.0}]
            if "uniqExact" in sql:
                return [{"total_cnt": 2, "uniq_cnt": 2}]
            return []

        def query_scalar(self, sql: str):
            if "sum(total_amount)" in sql.lower():
                return 1206.95
            return 0

    report = validate_contract_live(contract, pg_conn=FakePgConn(), ch_client=FakeChClient())
    assert not report.passed
    failed = {c.name for c in report.checks if not c.passed}
    assert failed == {"schema_column_types"}

