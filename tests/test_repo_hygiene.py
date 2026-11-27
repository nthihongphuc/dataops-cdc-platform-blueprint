"""Repository hygiene, configuration integrity, and clean-room security tests."""

from __future__ import annotations

import ast
import ipaddress
import json
import re
import xml.etree.ElementTree as ET
from pathlib import Path

import yaml

REPO_ROOT = Path(__file__).resolve().parent.parent

LF_CHECK_EXTENSIONS = {
    ".sh",
    ".sql",
    ".yml",
    ".yaml",
    ".xml",
    ".json",
    ".py",
    ".md",
    ".ini",
    ".txt",
}
IGNORED_DIRS = {".git", "__pycache__", ".pytest_cache", ".venv", "venv", "target", "logs"}

IPV4_RE = re.compile(r"(?<![A-Za-z0-9.])(\d{1,3}(?:\.\d{1,3}){3})(?![A-Za-z0-9.])")
RFC1918_NETWORKS = (
    ipaddress.IPv4Network((0x0A000000, 8)),
    ipaddress.IPv4Network((0xAC100000, 12)),
    ipaddress.IPv4Network((0xC0A80000, 16)),
)


def _iter_repo_files() -> list[Path]:
    files: list[Path] = []
    for path in sorted(REPO_ROOT.rglob("*")):
        if any(part in IGNORED_DIRS for part in path.parts):
            continue
        if path.is_file():
            files.append(path)
    return files


def test_docker_compose_is_valid_and_declares_core_services() -> None:
    compose = yaml.safe_load((REPO_ROOT / "docker-compose.yml").read_text(encoding="utf-8"))
    services = compose.get("services") or {}
    for expected in ("pg-oltp", "liquibase", "redpanda", "debezium", "clickhouse", "dbt"):
        assert expected in services, f"Missing service '{expected}' in docker-compose.yml"


def test_liquibase_changelog_master_references_existing_sql_files() -> None:
    changelog_path = REPO_ROOT / "migrations" / "changelog-master.xml"
    tree = ET.parse(changelog_path)
    root = tree.getroot()
    includes = [elem.attrib["file"] for elem in root if elem.tag.endswith("include")]
    assert len(includes) == 4
    for rel_file in includes:
        target = changelog_path.parent / rel_file
        assert target.is_file(), f"Missing Liquibase changeset file: {rel_file}"


def test_debezium_connector_json_is_valid_and_uses_smt() -> None:
    doc = json.loads(
        (REPO_ROOT / "debezium" / "connectors" / "pg_retail_connector.json").read_text(encoding="utf-8")
    )
    cfg = doc["config"]
    assert cfg["connector.class"] == "io.debezium.connector.postgresql.PostgresConnector"
    assert cfg["transforms"] == "unwrap"
    assert cfg["transforms.unwrap.type"] == "io.debezium.transforms.ExtractNewRecordState"
    assert cfg["transforms.unwrap.delete.handling.mode"] == "rewrite"
    assert cfg["transforms.unwrap.drop.tombstones"] == "true"
    assert cfg["database.password"].startswith("${")


def test_dbt_project_and_github_workflow_yaml_valid() -> None:
    dbt_proj = yaml.safe_load((REPO_ROOT / "dbt_project" / "dbt_project.yml").read_text(encoding="utf-8"))
    assert dbt_proj["name"] == "retail_analytics"

    sources = yaml.safe_load((REPO_ROOT / "dbt_project" / "models" / "sources.yml").read_text(encoding="utf-8"))
    src_tables = {t["name"] for t in sources["sources"][0]["tables"]}
    assert src_tables == {
        "raw_customers_cdc",
        "raw_products_cdc",
        "raw_orders_cdc",
        "raw_order_items_cdc",
    }

    schema = yaml.safe_load((REPO_ROOT / "dbt_project" / "models" / "schema.yml").read_text(encoding="utf-8"))
    model_names = {m["name"] for m in schema["models"]}
    assert {"stg_orders", "stg_customers", "mart_realtime_sales_hourly", "mart_customer_ltv"}.issubset(
        model_names
    )

    ci = yaml.safe_load((REPO_ROOT / ".github" / "workflows" / "dataops-ci.yml").read_text(encoding="utf-8"))
    assert "jobs" in ci and len(ci["jobs"]) >= 1


def test_pure_lf_line_endings_across_all_text_files() -> None:
    crlf_files: list[str] = []
    for path in _iter_repo_files():
        if path.suffix.lower() in LF_CHECK_EXTENSIONS or path.name in ("Dockerfile", "Makefile", ".env.example"):
            raw = path.read_bytes()
            if b"\r\n" in raw or b"\r" in raw:
                crlf_files.append(path.relative_to(REPO_ROOT).as_posix())
    assert crlf_files == [], f"Files containing CRLF/CR line endings: {crlf_files}"


def test_zero_private_rfc1918_ips_anywhere_in_repo() -> None:
    hits: list[str] = []
    for path in _iter_repo_files():
        if path.name == ".env":
            continue
        text = path.read_text(encoding="utf-8", errors="ignore")
        for line_no, line in enumerate(text.splitlines(), start=1):
            for match in IPV4_RE.finditer(line):
                try:
                    addr = ipaddress.IPv4Address(match.group(1))
                except ipaddress.AddressValueError:
                    continue
                if any(addr in net for net in RFC1918_NETWORKS):
                    hits.append(f"{path.relative_to(REPO_ROOT).as_posix()}:{line_no}:{match.group(1)}")
    assert hits == [], f"Private RFC1918 IPv4 addresses detected: {hits}"


def test_schema_evolution_drill_script_syntax_and_lf_endings() -> None:
    drill_path = REPO_ROOT / "scripts" / "drill_schema_evolution.py"
    assert drill_path.is_file(), "Missing scripts/drill_schema_evolution.py"
    raw = drill_path.read_bytes()
    assert b"\r" not in raw, "scripts/drill_schema_evolution.py must use pure LF line endings"
    tree = ast.parse(raw.decode("utf-8"), filename=str(drill_path))
    func_names = {node.name for node in ast.walk(tree) if isinstance(node, ast.FunctionDef)}
    assert "main" in func_names, "scripts/drill_schema_evolution.py must define main()"

