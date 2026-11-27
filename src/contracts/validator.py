#!/usr/bin/env python3
"""Declarative YAML Data Contract Validator & OLTP<->OLAP Reconciliation CLI.

Supports two execution modes:
- ``--mode offline``: validates YAML contract definitions (and optional JSON
  synthetic snapshots for unit tests & CI checks without live databases).
- ``--mode live``: queries live PostgreSQL OLTP and ClickHouse OLAP over HTTP
  to validate schema presence, ingestion freshness SLA, null rates, primary-key
  and column uniqueness, accepted enum values, and exact OLTP<->OLAP row count
  and GMV parity.
"""

from __future__ import annotations

import argparse
import json
import os
import re
import sys
from dataclasses import asdict, dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Mapping, Sequence

import requests
import yaml

try:
    from dotenv import load_dotenv
except ImportError:  # pragma: no cover
    load_dotenv = None

SAFE_IDENT_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


@dataclass(frozen=True)
class CheckResult:
    """Outcome of a single contract assertion."""

    name: str
    passed: bool
    detail: str
    observed: Any = None
    expected: Any = None

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass
class ContractReport:
    """Aggregated validation results for a single YAML data contract."""

    contract_id: str
    contract_path: str
    mode: str
    checks: list[CheckResult] = field(default_factory=list)

    @property
    def passed(self) -> bool:
        return all(c.passed for c in self.checks)

    def to_dict(self) -> dict[str, Any]:
        return {
            "contract_id": self.contract_id,
            "contract_path": self.contract_path,
            "mode": self.mode,
            "passed": self.passed,
            "checks": [c.to_dict() for c in self.checks],
        }


@dataclass
class ValidationSuiteReport:
    """Aggregated report across all validated YAML contracts."""

    mode: str
    contracts: list[ContractReport] = field(default_factory=list)

    @property
    def passed(self) -> bool:
        return bool(self.contracts) and all(c.passed for c in self.contracts)

    def to_dict(self) -> dict[str, Any]:
        return {
            "mode": self.mode,
            "passed": self.passed,
            "contract_count": len(self.contracts),
            "contracts": [c.to_dict() for c in self.contracts],
        }


def _assert_safe_ident(identifier: str, label: str) -> str:
    if not SAFE_IDENT_RE.match(identifier):
        raise ValueError(f"Unsafe SQL identifier for {label}: {identifier!r}")
    return identifier


def load_contract(path: Path) -> dict[str, Any]:
    """Load a YAML data contract from disk."""
    raw = yaml.safe_load(path.read_text(encoding="utf-8"))
    if not isinstance(raw, dict):
        raise ValueError(f"Contract {path} must deserialize to a YAML mapping.")
    return raw


def discover_contracts(contract_dir: Path | None, contract_files: Sequence[Path]) -> list[Path]:
    paths: list[Path] = []
    if contract_dir is not None:
        if not contract_dir.is_dir():
            raise FileNotFoundError(f"Contract directory not found: {contract_dir}")
        paths.extend(sorted(contract_dir.glob("*.yaml")))
        paths.extend(sorted(contract_dir.glob("*.yml")))
    for file_path in contract_files:
        if not file_path.is_file():
            raise FileNotFoundError(f"Contract file not found: {file_path}")
        paths.append(file_path)
    # Deduplicate preserving order
    deduped: list[Path] = []
    seen: set[Path] = set()
    for p in paths:
        resolved = p.resolve()
        if resolved not in seen:
            seen.add(resolved)
            deduped.append(p)
    return deduped


def validate_contract_definition(contract: Mapping[str, Any]) -> list[CheckResult]:
    """Validate structural integrity of a declarative YAML Data Contract."""
    checks: list[CheckResult] = []
    required_top = ("contract_id", "version", "owner", "source", "target", "sla", "schema")
    missing_top = [k for k in required_top if k not in contract or contract[k] in (None, "")]
    checks.append(
        CheckResult(
            name="contract_structure",
            passed=len(missing_top) == 0,
            detail="All required top-level fields present." if not missing_top else f"Missing top-level fields: {missing_top}",
            observed=sorted(contract.keys()),
            expected=list(required_top),
        )
    )

    schema_cfg = contract.get("schema") or {}
    columns = schema_cfg.get("columns") or []
    pk = schema_cfg.get("primary_key") or []
    col_names = [c.get("name") for c in columns if isinstance(c, dict) and c.get("name")]

    checks.append(
        CheckResult(
            name="contract_columns_defined",
            passed=len(col_names) > 0 and len(col_names) == len(set(col_names)),
            detail=(
                f"{len(col_names)} unique schema columns declared."
                if col_names and len(col_names) == len(set(col_names))
                else "Schema columns must be non-empty and uniquely named."
            ),
            observed=col_names,
        )
    )

    pk_valid = bool(pk) and all(col in col_names for col in pk)
    checks.append(
        CheckResult(
            name="contract_primary_key_valid",
            passed=pk_valid,
            detail=(
                f"Primary key {pk} declared in schema."
                if pk_valid
                else f"Primary key {pk} must be non-empty and exist in schema.columns."
            ),
            observed=pk,
            expected=col_names,
        )
    )

    sla = contract.get("sla") or {}
    max_fresh = sla.get("max_freshness_seconds")
    fresh_col = sla.get("freshness_column")
    sla_valid = isinstance(max_fresh, (int, float)) and max_fresh > 0 and bool(fresh_col)
    checks.append(
        CheckResult(
            name="contract_sla_valid",
            passed=sla_valid,
            detail=(
                f"Freshness SLA: {fresh_col} <= {max_fresh}s."
                if sla_valid
                else "SLA must define positive max_freshness_seconds and freshness_column."
            ),
            observed={"freshness_column": fresh_col, "max_freshness_seconds": max_fresh},
        )
    )
    return checks


def _parse_utc_timestamp(value: Any) -> datetime:
    if isinstance(value, datetime):
        return value if value.tzinfo else value.replace(tzinfo=timezone.utc)
    if isinstance(value, str):
        cleaned = value.strip().replace("Z", "+00:00")
        dt = datetime.fromisoformat(cleaned)
        return dt if dt.tzinfo else dt.replace(tzinfo=timezone.utc)
    raise ValueError(f"Unsupported timestamp value: {value!r}")


def validate_contract_offline(
    contract: Mapping[str, Any],
    olap_rows: Sequence[Mapping[str, Any]] | None = None,
    oltp_rows: Sequence[Mapping[str, Any]] | None = None,
    *,
    contract_path: str = "<memory>",
    now_utc: datetime | None = None,
) -> ContractReport:
    """Evaluate a data contract offline against YAML structure and optional row fixtures."""
    contract_id = str(contract.get("contract_id", "unknown"))
    report = ContractReport(contract_id=contract_id, contract_path=contract_path, mode="offline")
    report.checks.extend(validate_contract_definition(contract))

    if olap_rows is None:
        return report

    now_ref = now_utc or datetime.now(timezone.utc)
    schema_cfg = contract["schema"]
    columns = schema_cfg["columns"]
    pk_cols: list[str] = list(schema_cfg["primary_key"])

    # 1. Required columns present in dataset rows
    observed_cols: set[str] = set()
    for row in olap_rows:
        observed_cols.update(row.keys())
    expected_cols = [c["name"] for c in columns]
    missing_cols = [c for c in expected_cols if c not in observed_cols] if olap_rows else expected_cols
    report.checks.append(
        CheckResult(
            name="schema_columns",
            passed=len(olap_rows) > 0 and len(missing_cols) == 0,
            detail=(
                f"All {len(expected_cols)} required columns present in OLAP dataset."
                if len(olap_rows) > 0 and not missing_cols
                else f"Missing columns or empty OLAP dataset: {missing_cols}"
            ),
            observed=sorted(observed_cols),
            expected=expected_cols,
        )
    )

    total_rows = len(olap_rows)
    if total_rows == 0:
        return report

    # 2. Freshness SLA check
    sla = contract["sla"]
    fresh_col = sla["freshness_column"]
    max_fresh_sec = float(sla["max_freshness_seconds"])
    timestamps = [
        _parse_utc_timestamp(r[fresh_col])
        for r in olap_rows
        if r.get(fresh_col) is not None
    ]
    if not timestamps:
        report.checks.append(
            CheckResult(
                name="freshness_sla",
                passed=False,
                detail=f"No non-null timestamps found in '{fresh_col}'.",
                observed=None,
                expected=f"<= {max_fresh_sec}s",
            )
        )
    else:
        latest_ts = max(timestamps)
        lag_seconds = max(0.0, (now_ref - latest_ts).total_seconds())
        report.checks.append(
            CheckResult(
                name="freshness_sla",
                passed=lag_seconds <= max_fresh_sec,
                detail=f"Latest '{fresh_col}' lag is {lag_seconds:.2f}s (SLA <= {max_fresh_sec:.0f}s).",
                observed=round(lag_seconds, 2),
                expected=max_fresh_sec,
            )
        )

    # 3. Null rates, column uniqueness, and allowed values
    for col_spec in columns:
        col_name = col_spec["name"]
        max_null_rate = float(col_spec.get("max_null_rate", 0.0 if not col_spec.get("nullable", True) else 1.0))
        null_count = sum(1 for r in olap_rows if r.get(col_name) is None or r.get(col_name) == "")
        null_rate = null_count / total_rows
        report.checks.append(
            CheckResult(
                name=f"null_rate:{col_name}",
                passed=null_rate <= max_null_rate,
                detail=f"Column '{col_name}' null rate {null_rate:.4f} (max {max_null_rate:.4f}).",
                observed=round(null_rate, 6),
                expected=max_null_rate,
            )
        )

        if col_spec.get("unique"):
            vals = [r.get(col_name) for r in olap_rows]
            dup_count = len(vals) - len(set(vals))
            report.checks.append(
                CheckResult(
                    name=f"unique:{col_name}",
                    passed=dup_count == 0,
                    detail=f"Column '{col_name}' duplicates: {dup_count}.",
                    observed=dup_count,
                    expected=0,
                )
            )

        allowed = col_spec.get("allowed_values")
        if allowed:
            allowed_set = set(allowed)
            invalid_vals = sorted(
                {str(r.get(col_name)) for r in olap_rows if r.get(col_name) not in allowed_set}
            )
            report.checks.append(
                CheckResult(
                    name=f"allowed_values:{col_name}",
                    passed=len(invalid_vals) == 0,
                    detail=(
                        f"Column '{col_name}' values within allowed domain."
                        if not invalid_vals
                        else f"Column '{col_name}' unexpected values: {invalid_vals}"
                    ),
                    observed=invalid_vals,
                    expected=list(allowed),
                )
            )

    # 4. Primary key uniqueness
    pk_tuples = [tuple(r.get(k) for k in pk_cols) for r in olap_rows]
    pk_dups = len(pk_tuples) - len(set(pk_tuples))
    report.checks.append(
        CheckResult(
            name="primary_key_uniqueness",
            passed=pk_dups == 0,
            detail=f"Primary key {pk_cols} duplicate count: {pk_dups}.",
            observed=pk_dups,
            expected=0,
        )
    )

    # 5. OLTP <-> OLAP reconciliation (when oltp_rows supplied)
    recon = contract.get("reconciliation") or {}
    if recon.get("enabled") and oltp_rows is not None:
        max_row_diff = int(recon.get("max_row_count_diff", 0))
        row_diff = abs(len(oltp_rows) - len(olap_rows))
        report.checks.append(
            CheckResult(
                name="oltp_olap_row_count_parity",
                passed=row_diff <= max_row_diff,
                detail=(
                    f"OLTP rows={len(oltp_rows)}, OLAP rows={len(olap_rows)}, "
                    f"abs_diff={row_diff} (tolerance <= {max_row_diff})."
                ),
                observed={"oltp": len(oltp_rows), "olap": len(olap_rows), "abs_diff": row_diff},
                expected=f"<= {max_row_diff}",
            )
        )

        for metric in recon.get("metric_checks") or []:
            metric_name = metric["name"]
            col = metric.get("metric_column")
            agg = str(metric.get("aggregation", "sum")).lower()
            tol = float(metric.get("max_abs_diff", 0.01))
            if col and agg == "sum":
                oltp_val = sum(float(r.get(col) or 0.0) for r in oltp_rows)
                olap_val = sum(float(r.get(col) or 0.0) for r in olap_rows)
                abs_diff = abs(oltp_val - olap_val)
                report.checks.append(
                    CheckResult(
                        name=f"metric_parity:{metric_name}",
                        passed=abs_diff <= tol,
                        detail=(
                            f"Metric '{metric_name}' OLTP={oltp_val:.2f}, OLAP={olap_val:.2f}, "
                            f"abs_diff={abs_diff:.4f} (tolerance <= {tol})."
                        ),
                        observed={"oltp": round(oltp_val, 4), "olap": round(olap_val, 4), "abs_diff": round(abs_diff, 4)},
                        expected=f"<= {tol}",
                    )
                )

    return report


class ClickHouseHttpClient:
    """Minimal HTTP query client for ClickHouse using standard requests."""

    def __init__(self, base_url: str, user: str = "default", password: str = "", timeout: int = 15) -> None:
        self.base_url = base_url.rstrip("/")
        self.user = user
        self.password = password
        self.timeout = timeout

    def _auth_headers(self) -> dict[str, str]:
        headers: dict[str, str] = {}
        if self.user:
            headers["X-ClickHouse-User"] = self.user
        if self.password:
            headers["X-ClickHouse-Key"] = self.password
        return headers

    def query_json_rows(self, sql: str) -> list[dict[str, Any]]:
        query = f"{sql.strip().rstrip(';')} FORMAT JSONEachRow"
        resp = requests.post(
            f"{self.base_url}/",
            headers=self._auth_headers(),
            data=query.encode("utf-8"),
            timeout=self.timeout,
        )
        if resp.status_code != 200:
            raise RuntimeError(f"ClickHouse HTTP {resp.status_code}: {resp.text.strip()}")
        rows: list[dict[str, Any]] = []
        for line in resp.text.splitlines():
            line = line.strip()
            if line:
                rows.append(json.loads(line))
        return rows

    def query_scalar(self, sql: str) -> Any:
        rows = self.query_json_rows(sql)
        if not rows:
            return None
        first_row = rows[0]
        return next(iter(first_row.values()))


def _unwrap_clickhouse_type(ch_type: str) -> str:
    """Strip ClickHouse LowCardinality(...) and Nullable(...) wrappers."""
    cur = ch_type.strip()
    changed = True
    while changed:
        changed = False
        for wrapper in ("LowCardinality(", "Nullable("):
            if cur.startswith(wrapper) and cur.endswith(")"):
                cur = cur[len(wrapper) : -1].strip()
                changed = True
    return cur


def clickhouse_type_matches(observed_type: str, expected_type: str) -> bool:
    """Check whether an observed ClickHouse column type satisfies the contract expected_type."""
    obs_core = _unwrap_clickhouse_type(observed_type)
    exp_core = _unwrap_clickhouse_type(expected_type)
    obs_lower = obs_core.lower()
    exp_lower = exp_core.lower()

    if obs_lower == exp_lower:
        return True

    # Base type without parameters, e.g. Decimal(12, 2) -> decimal, DateTime64(6, 'UTC') -> datetime64
    obs_base = obs_lower.split("(", 1)[0].strip()
    if "(" not in exp_lower:
        if obs_base == exp_lower:
            return True
        if exp_lower == "decimal" and obs_base in {"decimal", "decimal32", "decimal64", "decimal128", "decimal256"}:
            return True
        if exp_lower == "string" and obs_base in {"string", "fixedstring"}:
            return True
    return False


def validate_contract_live(
    contract: Mapping[str, Any],
    pg_conn: Any,
    ch_client: ClickHouseHttpClient,
    *,
    contract_path: str = "<live>",
) -> ContractReport:
    """Validate a YAML data contract against live PostgreSQL OLTP and ClickHouse OLAP."""
    contract_id = str(contract.get("contract_id", "unknown"))
    report = ContractReport(contract_id=contract_id, contract_path=contract_path, mode="live")
    report.checks.extend(validate_contract_definition(contract))
    if not report.passed:
        return report

    src_schema = _assert_safe_ident(str(contract["source"]["schema"]), "source.schema")
    src_table = _assert_safe_ident(str(contract["source"]["table"]), "source.table")
    tgt_db = _assert_safe_ident(str(contract["target"]["database"]), "target.database")
    tgt_table = _assert_safe_ident(str(contract["target"]["table"]), "target.table")
    fq_target = f"{tgt_db}.{tgt_table}"

    # 1. Schema columns check in ClickHouse system.columns
    col_rows = ch_client.query_json_rows(
        f"SELECT name, type FROM system.columns "
        f"WHERE database = '{tgt_db}' AND table = '{tgt_table}'"
    )
    ch_cols = {r["name"]: r["type"] for r in col_rows}
    expected_cols = [c["name"] for c in contract["schema"]["columns"]]
    missing_cols = [c for c in expected_cols if c not in ch_cols]
    report.checks.append(
        CheckResult(
            name="schema_columns",
            passed=len(missing_cols) == 0,
            detail=(
                f"All {len(expected_cols)} required columns exist in {fq_target}."
                if not missing_cols
                else f"Missing columns in {fq_target}: {missing_cols}"
            ),
            observed=sorted(ch_cols.keys()),
            expected=expected_cols,
        )
    )
    if missing_cols:
        return report

    # 1b. Schema column type compatibility check
    type_mismatches: list[str] = []
    observed_types: dict[str, str] = {}
    expected_types: dict[str, str] = {}
    for col_spec in contract["schema"]["columns"]:
        col_name = str(col_spec["name"])
        exp_type = col_spec.get("expected_type")
        if exp_type:
            obs_type = ch_cols[col_name]
            observed_types[col_name] = obs_type
            expected_types[col_name] = str(exp_type)
            if not clickhouse_type_matches(obs_type, str(exp_type)):
                type_mismatches.append(f"{col_name} (observed={obs_type}, expected={exp_type})")

    report.checks.append(
        CheckResult(
            name="schema_column_types",
            passed=len(type_mismatches) == 0,
            detail=(
                f"All {len(expected_types)} declared column types match in {fq_target}."
                if not type_mismatches
                else f"Column type mismatches in {fq_target}: {', '.join(type_mismatches)}"
            ),
            observed=observed_types,
            expected=expected_types,
        )
    )

    # 2. Freshness SLA check
    sla = contract["sla"]
    fresh_col = _assert_safe_ident(str(sla["freshness_column"]), "sla.freshness_column")
    max_fresh_sec = float(sla["max_freshness_seconds"])
    fresh_res = ch_client.query_json_rows(
        f"SELECT count() AS row_cnt, "
        f"dateDiff('second', max({fresh_col}), now64(3)) AS lag_sec "
        f"FROM {fq_target}"
    )[0]
    olap_count = int(fresh_res["row_cnt"])
    lag_sec = max(0.0, float(fresh_res["lag_sec"])) if olap_count > 0 else float("inf")
    report.checks.append(
        CheckResult(
            name="freshness_sla",
            passed=olap_count > 0 and lag_sec <= max_fresh_sec,
            detail=(
                f"{fq_target} row_count={olap_count}, latest '{fresh_col}' lag={lag_sec:.1f}s "
                f"(SLA <= {max_fresh_sec:.0f}s)."
            ),
            observed=round(lag_sec, 2) if olap_count > 0 else None,
            expected=max_fresh_sec,
        )
    )

    # 3. Null rates, column uniqueness, allowed values
    for col_spec in contract["schema"]["columns"]:
        col_name = _assert_safe_ident(str(col_spec["name"]), "column.name")
        max_null_rate = float(col_spec.get("max_null_rate", 0.0 if not col_spec.get("nullable", True) else 1.0))
        ch_type = ch_cols[col_name]
        if "String" in ch_type:
            null_expr = f"countIf(isNull({col_name}) OR {col_name} = '')"
        else:
            null_expr = f"countIf(isNull({col_name}))"
        null_cnt = int(ch_client.query_scalar(f"SELECT {null_expr} AS null_cnt FROM {fq_target}"))
        null_rate = (null_cnt / olap_count) if olap_count > 0 else 1.0
        report.checks.append(
            CheckResult(
                name=f"null_rate:{col_name}",
                passed=null_rate <= max_null_rate,
                detail=f"Column '{col_name}' null rate {null_rate:.4f} (max {max_null_rate:.4f}).",
                observed=round(null_rate, 6),
                expected=max_null_rate,
            )
        )

        if col_spec.get("unique"):
            uniq_res = ch_client.query_json_rows(
                f"SELECT count() AS total_cnt, uniqExact({col_name}) AS uniq_cnt FROM {fq_target}"
            )[0]
            dup_cnt = int(uniq_res["total_cnt"]) - int(uniq_res["uniq_cnt"])
            report.checks.append(
                CheckResult(
                    name=f"unique:{col_name}",
                    passed=dup_cnt == 0,
                    detail=f"Column '{col_name}' duplicate rows: {dup_cnt}.",
                    observed=dup_cnt,
                    expected=0,
                )
            )

        allowed = col_spec.get("allowed_values")
        if allowed:
            escaped_vals = ", ".join("'" + str(v).replace("'", "''") + "'" for v in allowed)
            bad_cnt = int(
                ch_client.query_scalar(
                    f"SELECT countIf({col_name} NOT IN ({escaped_vals})) FROM {fq_target}"
                )
            )
            report.checks.append(
                CheckResult(
                    name=f"allowed_values:{col_name}",
                    passed=bad_cnt == 0,
                    detail=f"Column '{col_name}' out-of-domain rows: {bad_cnt}.",
                    observed=bad_cnt,
                    expected=0,
                )
            )

    # 4. Primary key uniqueness
    pk_cols = [_assert_safe_ident(str(c), "primary_key") for c in contract["schema"]["primary_key"]]
    pk_expr = pk_cols[0] if len(pk_cols) == 1 else f"tuple({', '.join(pk_cols)})"
    pk_res = ch_client.query_json_rows(
        f"SELECT count() AS total_cnt, uniqExact({pk_expr}) AS uniq_cnt FROM {fq_target}"
    )[0]
    pk_dups = int(pk_res["total_cnt"]) - int(pk_res["uniq_cnt"])
    report.checks.append(
        CheckResult(
            name="primary_key_uniqueness",
            passed=pk_dups == 0,
            detail=f"Primary key {pk_cols} duplicates in {fq_target}: {pk_dups}.",
            observed=pk_dups,
            expected=0,
        )
    )

    # 5. Live OLTP <-> OLAP reconciliation
    recon = contract.get("reconciliation") or {}
    if recon.get("enabled"):
        with pg_conn.cursor() as cur:
            cur.execute(f'SELECT COUNT(*) FROM "{src_schema}"."{src_table}"')
            pg_count = int(cur.fetchone()[0])

        max_row_diff = int(recon.get("max_row_count_diff", 0))
        row_diff = abs(pg_count - olap_count)
        report.checks.append(
            CheckResult(
                name="oltp_olap_row_count_parity",
                passed=row_diff <= max_row_diff,
                detail=(
                    f"PostgreSQL {src_schema}.{src_table}={pg_count} vs ClickHouse {fq_target}={olap_count} "
                    f"(abs_diff={row_diff}, tolerance <= {max_row_diff})."
                ),
                observed={"oltp": pg_count, "olap": olap_count, "abs_diff": row_diff},
                expected=f"<= {max_row_diff}",
            )
        )

        for metric in recon.get("metric_checks") or []:
            metric_name = metric["name"]
            tol = float(metric.get("max_abs_diff", 0.01))
            with pg_conn.cursor() as cur:
                cur.execute(metric["oltp_sql"])
                oltp_val = float(cur.fetchone()[0])
            olap_val = float(ch_client.query_scalar(metric["olap_sql"]))
            abs_diff = abs(oltp_val - olap_val)
            report.checks.append(
                CheckResult(
                    name=f"metric_parity:{metric_name}",
                    passed=abs_diff <= tol,
                    detail=(
                        f"Metric '{metric_name}': OLTP={oltp_val:.2f}, OLAP={olap_val:.2f}, "
                        f"abs_diff={abs_diff:.4f} (tolerance <= {tol})."
                    ),
                    observed={"oltp": round(oltp_val, 4), "olap": round(olap_val, 4), "abs_diff": round(abs_diff, 4)},
                    expected=f"<= {tol}",
                )
            )

    return report


def format_text_report(suite: ValidationSuiteReport) -> str:
    lines = [
        f"Data Contracts Validator | Mode: {suite.mode} | Contracts: {len(suite.contracts)}",
        f"OVERALL STATUS: {'PASS' if suite.passed else 'FAIL'}",
        "=" * 78,
    ]
    for c_rep in suite.contracts:
        status_tag = "PASS" if c_rep.passed else "FAIL"
        lines.append(f"[{status_tag}] {c_rep.contract_id} ({c_rep.contract_path})")
        for chk in c_rep.checks:
            mark = "OK  " if chk.passed else "FAIL"
            lines.append(f"  - [{mark}] {chk.name}: {chk.detail}")
    return "\n".join(lines)


def build_arg_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="contracts_validator",
        description="Validate YAML Data Contracts offline or live against PostgreSQL & ClickHouse.",
    )
    parser.add_argument(
        "--contract-dir",
        type=Path,
        default=None,
        help="Directory containing *.yaml / *.yml contract files.",
    )
    parser.add_argument(
        "--contract",
        type=Path,
        action="append",
        default=[],
        help="Specific contract YAML file (repeatable).",
    )
    parser.add_argument(
        "--mode",
        choices=("offline", "live"),
        default="offline",
        help="Validation mode: 'offline' (YAML schema/fixtures) or 'live' (Postgres + ClickHouse).",
    )
    parser.add_argument(
        "--fixture",
        type=Path,
        default=None,
        help="Optional JSON fixture file containing {contract_id: {olap_rows: [...], oltp_rows: [...]}} for offline mode.",
    )
    parser.add_argument(
        "--format",
        choices=("text", "json"),
        default="text",
        help="Output format (default: text).",
    )
    return parser


def _build_clickhouse_client_from_env() -> ClickHouseHttpClient:
    """Create a ClickHouseHttpClient from environment variables with safe local defaults."""
    explicit_url = os.getenv("CLICKHOUSE_URL", "").strip()
    if explicit_url:
        base_url = explicit_url
    else:
        ch_host = os.getenv("CLICKHOUSE_HOST_EXTERNAL", "127.0.0.1").strip() or "127.0.0.1"
        ch_port = os.getenv("CLICKHOUSE_HTTP_PORT", "28123").strip() or "28123"
        base_url = f"http://{ch_host}:{ch_port}"

    return ClickHouseHttpClient(
        base_url=base_url,
        user=os.getenv("CLICKHOUSE_USER", "analytics"),
        password=os.getenv("CLICKHOUSE_PASSWORD", "CHANGE_ME_LOCAL_CH_PWD"),
    )


def main(argv: Sequence[str] | None = None) -> int:
    parser = build_arg_parser()
    args = parser.parse_args(argv)

    if load_dotenv is not None:
        repo_env = Path(__file__).resolve().parents[2] / ".env"
        if repo_env.is_file():
            load_dotenv(repo_env, override=False)
        load_dotenv(override=False)

    try:
        contract_paths = discover_contracts(args.contract_dir, args.contract)
    except OSError as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 2

    if not contract_paths:
        print("ERROR: No contract YAML files found. Pass --contract-dir or --contract.", file=sys.stderr)
        return 2

    suite = ValidationSuiteReport(mode=args.mode)

    if args.mode == "offline":
        fixtures: dict[str, Any] = {}
        if args.fixture is not None:
            fixtures = json.loads(args.fixture.read_text(encoding="utf-8"))
        for path in contract_paths:
            doc = load_contract(path)
            cid = str(doc.get("contract_id", ""))
            fx = fixtures.get(cid)
            report = validate_contract_offline(
                doc,
                olap_rows=fx.get("olap_rows") if fx else None,
                oltp_rows=fx.get("oltp_rows") if fx else None,
                contract_path=path.as_posix(),
            )
            suite.contracts.append(report)
    else:
        import psycopg2

        try:
            pg_conn = psycopg2.connect(
                host=os.getenv("PG_HOST", "127.0.0.1"),
                port=int(os.getenv("PG_HOST_PORT", "25432")),
                dbname=os.getenv("PG_DB", "retail_oltp"),
                user=os.getenv("PG_ADMIN_USER", "retail_admin"),
                password=os.getenv("PG_ADMIN_PASSWORD", "CHANGE_ME_LOCAL_PG_PWD"),
            )
        except Exception as exc:  # noqa: BLE001
            print(f"ERROR: PostgreSQL connection failed: {exc}", file=sys.stderr)
            return 2

        ch_client = _build_clickhouse_client_from_env()
        try:
            for path in contract_paths:
                doc = load_contract(path)
                report = validate_contract_live(
                    doc,
                    pg_conn=pg_conn,
                    ch_client=ch_client,
                    contract_path=path.as_posix(),
                )
                suite.contracts.append(report)
        except Exception as exc:  # noqa: BLE001
            print(f"ERROR: Live contract validation failed: {exc}", file=sys.stderr)
            return 2
        finally:
            pg_conn.close()

    if args.format == "json":
        print(json.dumps(suite.to_dict(), indent=2))
    else:
        print(format_text_report(suite))

    return 0 if suite.passed else 1


if __name__ == "__main__":
    raise SystemExit(main())
