#!/usr/bin/env python3
"""End-to-End Live Verification for Real-Time CDC -> ClickHouse -> dbt -> Data Contracts.

Verifies the complete DataOps & CDC platform against live Docker containers:
1. Confirms Liquibase schema migrations & initial seed data on PostgreSQL 16.
2. Registers the Debezium PostgreSQL connector (idempotent PUT) and waits until RUNNING.
3. Confirms initial snapshot lands in ClickHouse ``retail_cdc.raw_*_cdc``.
4. Executes live PostgreSQL INSERT, UPDATE, same-millisecond double-UPDATE, and DELETE
   mutations fenced by PostgreSQL WAL LSN and ClickHouse ``_version`` so repeat runs are
   100% idempotent and measure genuine live CDC latency every time.
5. Runs ``dbt build`` and ``dbt source freshness`` inside Docker and asserts all
   models + tests pass and live mutations are reflected accurately in marts.
6. Runs live YAML Data Contracts validation (schema columns/types, SLA, OLTP <-> OLAP parity).
"""

from __future__ import annotations

import json
import os
import subprocess
import sys
import time
from pathlib import Path
from typing import Any

import psycopg2
import requests
from dotenv import load_dotenv

REPO_ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(REPO_ROOT))

from src.contracts.validator import ClickHouseHttpClient  # noqa: E402

CONNECTOR_NAME = "retail-pg-cdc-connector"
CONNECTOR_TEMPLATE = REPO_ROOT / "debezium" / "connectors" / "pg_retail_connector.json"
COMPOSE_PROJECT = os.getenv("COMPOSE_PROJECT_NAME", "dataops_cdc")


def _wait_until(description: str, predicate, timeout_s: float = 60.0, poll_s: float = 0.2) -> Any:
    deadline = time.monotonic() + timeout_s
    last_err: Exception | None = None
    while time.monotonic() < deadline:
        try:
            result = predicate()
            if result:
                return result
        except Exception as exc:  # noqa: BLE001
            last_err = exc
        time.sleep(poll_s)
    err_detail = f" (last error: {last_err})" if last_err else ""
    raise TimeoutError(f"Timed out after {timeout_s:.1f}s waiting for: {description}{err_detail}")


def _pg_current_lsn(pg_conn: Any) -> int:
    with pg_conn.cursor() as cur:
        cur.execute("SELECT (pg_current_wal_lsn() - '0/0'::pg_lsn)::bigint")
        return int(cur.fetchone()[0])


def _ch_max_version(ch: ClickHouseHttpClient, raw_table: str, pk_col: str, pk_val: int) -> int:
    val = ch.query_scalar(
        f"SELECT coalesce(max(_version), toUInt64(0)) FROM {raw_table} WHERE {pk_col} = {pk_val}"
    )
    return int(val or 0)


def _register_debezium_connector(debezium_url: str, pg_db: str, cdc_user: str, cdc_password: str) -> None:
    doc = json.loads(CONNECTOR_TEMPLATE.read_text(encoding="utf-8"))
    cfg = dict(doc["config"])
    for key, val in list(cfg.items()):
        if isinstance(val, str):
            cfg[key] = (
                val.replace("${PG_DB}", pg_db)
                .replace("${PG_CDC_USER}", cdc_user)
                .replace("${PG_CDC_PASSWORD}", cdc_password)
            )

    _wait_until(
        "Debezium Connect REST API readiness",
        lambda: requests.get(f"{debezium_url}/connectors", timeout=5).status_code == 200,
        timeout_s=90.0,
        poll_s=1.0,
    )

    resp = requests.put(
        f"{debezium_url}/connectors/{CONNECTOR_NAME}/config",
        headers={"Content-Type": "application/json"},
        json=cfg,
        timeout=15,
    )
    if resp.status_code not in (200, 201):
        raise RuntimeError(f"Failed to register connector: HTTP {resp.status_code} -> {resp.text}")

    def _is_running() -> bool:
        st_resp = requests.get(f"{debezium_url}/connectors/{CONNECTOR_NAME}/status", timeout=5)
        if st_resp.status_code != 200:
            return False
        payload = st_resp.json()
        conn_state = payload.get("connector", {}).get("state")
        tasks = payload.get("tasks") or []
        return conn_state == "RUNNING" and len(tasks) > 0 and all(t.get("state") == "RUNNING" for t in tasks)

    _wait_until(f"Debezium connector '{CONNECTOR_NAME}' RUNNING", _is_running, timeout_s=60.0, poll_s=1.0)
    print(f"[PASS] Debezium connector '{CONNECTOR_NAME}' is RUNNING.")


def main() -> int:
    load_dotenv(REPO_ROOT / ".env", override=False)

    pg_host = os.getenv("PG_HOST", "127.0.0.1")
    pg_port = int(os.getenv("PG_HOST_PORT", "25432"))
    pg_db = os.getenv("PG_DB", "retail_oltp")
    pg_admin_user = os.getenv("PG_ADMIN_USER", "retail_admin")
    pg_cdc_user = os.getenv("PG_CDC_USER", "debezium_cdc")
    pg_cdc_password = os.getenv("PG_CDC_PASSWORD", "CHANGE_ME_LOCAL_CDC_PWD")

    debezium_url = f"http://127.0.0.1:{os.getenv('DEBEZIUM_PORT', '28083')}"
    ch_url = f"http://{os.getenv('CLICKHOUSE_HOST_EXTERNAL', '127.0.0.1')}:{os.getenv('CLICKHOUSE_HTTP_PORT', '28123')}"
    ch_user = os.getenv("CLICKHOUSE_USER", "analytics")

    ch = ClickHouseHttpClient(
        base_url=ch_url,
        user=ch_user,
        password=os.getenv("CLICKHOUSE_PASSWORD", "CHANGE_ME_LOCAL_CH_PWD"),
    )

    print("=" * 78)
    print("STEP 1: Verify PostgreSQL OLTP Liquibase migrations & initial seed counts")
    print("=" * 78)
    pg_conn = psycopg2.connect(
        host=pg_host,
        port=pg_port,
        dbname=pg_db,
        user=pg_admin_user,
        password=os.getenv("PG_ADMIN_PASSWORD", "CHANGE_ME_LOCAL_PG_PWD"),
    )
    pg_conn.autocommit = False

    try:
        with pg_conn.cursor() as cur:
            cur.execute("SELECT COUNT(*) FROM public.databasechangelog")
            changeset_count = int(cur.fetchone()[0])
            assert changeset_count >= 4, f"Expected >= 4 Liquibase changesets, found {changeset_count}"

            initial_counts: dict[str, int] = {}
            for tbl in ("customers", "products", "orders", "order_items"):
                cur.execute(f"SELECT COUNT(*) FROM public.{tbl}")
                initial_counts[tbl] = int(cur.fetchone()[0])

        print(f"[PASS] Liquibase applied {changeset_count} changesets. Initial PG counts: {initial_counts}")

        print("\n" + "=" * 78)
        print("STEP 2: Register Debezium connector & verify initial snapshot in ClickHouse")
        print("=" * 78)
        _register_debezium_connector(debezium_url, pg_db, pg_cdc_user, pg_cdc_password)

        for tbl, expected_cnt in initial_counts.items():
            raw_tbl = f"retail_cdc.raw_{tbl}_cdc"
            _wait_until(
                f"ClickHouse initial snapshot for {raw_tbl} >= {expected_cnt}",
                lambda t=raw_tbl, c=expected_cnt: int(ch.query_scalar(f"SELECT count() FROM {t}")) >= c,
                timeout_s=60.0,
                poll_s=0.5,
            )
            ch_cnt = int(ch.query_scalar(f"SELECT count() FROM {raw_tbl}"))
            print(f"[PASS] Snapshot landed in {raw_tbl}: {ch_cnt} rows (PG={expected_cnt})")

        print("\n" + "=" * 78)
        print("STEP 3: Live CDC Mutation Drill (INSERT + UPDATE + DOUBLE-UPDATE + DELETE)")
        print("=" * 78)

        # Clean up synthetic test rows if script is re-run on an existing stack,
        # and wait for any cleanup DELETE CDC events to flush before starting the drill.
        pre_clean_lsn = _pg_current_lsn(pg_conn)
        prev_ver_9001 = _ch_max_version(ch, "retail_cdc.raw_orders_cdc", "order_id", 9001)
        prev_ver_9002 = _ch_max_version(ch, "retail_cdc.raw_orders_cdc", "order_id", 9002)
        prev_ver_9501 = _ch_max_version(ch, "retail_cdc.raw_order_items_cdc", "order_item_id", 9501)

        with pg_conn.cursor() as cur:
            cur.execute("DELETE FROM public.order_items WHERE order_item_id = 9501")
            deleted_9501 = cur.rowcount
            cur.execute("DELETE FROM public.orders WHERE order_id = 9001")
            deleted_9001 = cur.rowcount
            cur.execute("DELETE FROM public.orders WHERE order_id = 9002")
            deleted_9002 = cur.rowcount
        pg_conn.commit()

        if deleted_9501 > 0:
            _wait_until(
                "ClickHouse cleanup DELETE for order_item_id=9501",
                lambda: int(
                    ch.query_scalar(
                        f"SELECT count() FROM retail_cdc.raw_order_items_cdc "
                        f"WHERE order_item_id = 9501 AND _op = 'd' AND _is_deleted = 1 "
                        f"AND _source_lsn >= {pre_clean_lsn} AND _version > {prev_ver_9501}"
                    )
                )
                >= 1,
                timeout_s=30.0,
                poll_s=0.1,
            )
        if deleted_9001 > 0:
            _wait_until(
                "ClickHouse cleanup DELETE for order_id=9001",
                lambda: int(
                    ch.query_scalar(
                        f"SELECT count() FROM retail_cdc.raw_orders_cdc "
                        f"WHERE order_id = 9001 AND _op = 'd' AND _is_deleted = 1 "
                        f"AND _source_lsn >= {pre_clean_lsn} AND _version > {prev_ver_9001}"
                    )
                )
                >= 1,
                timeout_s=30.0,
                poll_s=0.1,
            )
        if deleted_9002 > 0:
            _wait_until(
                "ClickHouse cleanup DELETE for order_id=9002",
                lambda: int(
                    ch.query_scalar(
                        f"SELECT count() FROM retail_cdc.raw_orders_cdc "
                        f"WHERE order_id = 9002 AND _op = 'd' AND _is_deleted = 1 "
                        f"AND _source_lsn >= {pre_clean_lsn} AND _version > {prev_ver_9002}"
                    )
                )
                >= 1,
                timeout_s=30.0,
                poll_s=0.1,
            )

        # 3a. Live INSERT (LSN + _version fenced)
        pre_insert_lsn = _pg_current_lsn(pg_conn)
        prev_ver_9001 = _ch_max_version(ch, "retail_cdc.raw_orders_cdc", "order_id", 9001)
        prev_ver_9501 = _ch_max_version(ch, "retail_cdc.raw_order_items_cdc", "order_item_id", 9501)

        with pg_conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO public.orders (order_id, customer_id, status, currency, total_amount, order_ts, updated_at)
                VALUES (9001, 1, 'PENDING', 'USD', 199.95, NOW(), NOW())
                """
            )
            cur.execute(
                """
                INSERT INTO public.order_items (order_item_id, order_id, product_id, quantity, unit_price, line_total, created_at)
                VALUES (9501, 9001, 102, 1, 199.95, 199.95, NOW())
                """
            )
        pg_conn.commit()
        t_insert_commit = time.perf_counter()

        _wait_until(
            "ClickHouse CDC INSERT event for order_id=9001",
            lambda: int(
                ch.query_scalar(
                    f"SELECT count() FROM retail_cdc.raw_orders_cdc "
                    f"WHERE order_id = 9001 AND _op = 'c' AND status = 'PENDING' "
                    f"AND _source_lsn >= {pre_insert_lsn} AND _version > {prev_ver_9001}"
                )
            )
            >= 1,
            timeout_s=30.0,
            poll_s=0.1,
        )
        insert_latency_ms = round((time.perf_counter() - t_insert_commit) * 1000.0, 1)

        _wait_until(
            "ClickHouse CDC INSERT event for order_item_id=9501",
            lambda: int(
                ch.query_scalar(
                    f"SELECT count() FROM retail_cdc.raw_order_items_cdc "
                    f"WHERE order_item_id = 9501 AND _op = 'c' "
                    f"AND _source_lsn >= {pre_insert_lsn} AND _version > {prev_ver_9501}"
                )
            )
            >= 1,
            timeout_s=30.0,
            poll_s=0.1,
        )
        print(f"[PASS] Live INSERT (order_id=9001, $199.95 PENDING) arrived in ClickHouse in {insert_latency_ms} ms")

        # 3b. Live UPDATE (LSN + _version fenced)
        pre_update_lsn = _pg_current_lsn(pg_conn)
        prev_ver_9001 = _ch_max_version(ch, "retail_cdc.raw_orders_cdc", "order_id", 9001)

        with pg_conn.cursor() as cur:
            cur.execute(
                """
                UPDATE public.orders
                SET status = 'PAID', total_amount = 249.95, updated_at = NOW()
                WHERE order_id = 9001
                """
            )
        pg_conn.commit()
        t_update_commit = time.perf_counter()

        _wait_until(
            "ClickHouse CDC UPDATE event for order_id=9001",
            lambda: int(
                ch.query_scalar(
                    f"SELECT count() FROM retail_cdc.raw_orders_cdc "
                    f"WHERE order_id = 9001 AND _op = 'u' AND status = 'PAID' AND total_amount = 249.95 "
                    f"AND _source_lsn >= {pre_update_lsn} AND _version > {prev_ver_9001}"
                )
            )
            >= 1,
            timeout_s=30.0,
            poll_s=0.1,
        )
        update_latency_ms = round((time.perf_counter() - t_update_commit) * 1000.0, 1)
        print(f"[PASS] Live UPDATE (order_id=9001 -> $249.95 PAID) arrived in ClickHouse in {update_latency_ms} ms")

        # 3c. Transient order 9002: INSERT -> rapid same-transaction double UPDATE -> DELETE
        pre_ins_9002_lsn = _pg_current_lsn(pg_conn)
        prev_ver_9002 = _ch_max_version(ch, "retail_cdc.raw_orders_cdc", "order_id", 9002)

        with pg_conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO public.orders (order_id, customer_id, status, currency, total_amount, order_ts, updated_at)
                VALUES (9002, 2, 'PENDING', 'USD', 75.00, NOW(), NOW())
                """
            )
        pg_conn.commit()
        _wait_until(
            "ClickHouse CDC INSERT event for transient order_id=9002",
            lambda: int(
                ch.query_scalar(
                    f"SELECT count() FROM retail_cdc.raw_orders_cdc "
                    f"WHERE order_id = 9002 AND _op = 'c' "
                    f"AND _source_lsn >= {pre_ins_9002_lsn} AND _version > {prev_ver_9002}"
                )
            )
            >= 1,
            timeout_s=30.0,
            poll_s=0.1,
        )

        # Rapid intra-millisecond double UPDATE inside a single transaction (verifies LSN ordering)
        pre_dbl_lsn = _pg_current_lsn(pg_conn)
        prev_ver_9002 = _ch_max_version(ch, "retail_cdc.raw_orders_cdc", "order_id", 9002)
        with pg_conn.cursor() as cur:
            cur.execute(
                "UPDATE public.orders SET status = 'PAID', total_amount = 80.00, updated_at = NOW() WHERE order_id = 9002"
            )
            cur.execute(
                "UPDATE public.orders SET status = 'SHIPPED', total_amount = 85.00, updated_at = NOW() WHERE order_id = 9002"
            )
        pg_conn.commit()
        _wait_until(
            "ClickHouse deterministic LSN resolution for rapid same-tx double UPDATE on order_id=9002",
            lambda: int(
                ch.query_scalar(
                    f"SELECT count() FROM retail_cdc.raw_orders_cdc "
                    f"WHERE order_id = 9002 AND _op = 'u' AND status = 'SHIPPED' AND total_amount = 85.00 "
                    f"AND _source_lsn >= {pre_dbl_lsn} AND _version > {prev_ver_9002}"
                )
            )
            >= 1,
            timeout_s=30.0,
            poll_s=0.1,
        )
        latest_9002 = ch.query_json_rows(
            "SELECT status, toFloat64(total_amount) AS total_amount, _version "
            "FROM retail_cdc.raw_orders_cdc WHERE order_id = 9002 ORDER BY _version DESC LIMIT 1"
        )[0]
        assert latest_9002["status"] == "SHIPPED" and abs(float(latest_9002["total_amount"]) - 85.0) < 0.001, (
            f"Same-ms double UPDATE resolved unexpectedly: {latest_9002}"
        )
        print("[PASS] Rapid same-ms double UPDATE (order_id=9002: $80 PAID -> $85 SHIPPED) ordered deterministically via LSN")

        # Live DELETE on order_id=9002
        pre_del_lsn = _pg_current_lsn(pg_conn)
        prev_ver_9002 = _ch_max_version(ch, "retail_cdc.raw_orders_cdc", "order_id", 9002)

        with pg_conn.cursor() as cur:
            cur.execute("DELETE FROM public.orders WHERE order_id = 9002")
        pg_conn.commit()
        t_delete_commit = time.perf_counter()

        _wait_until(
            "ClickHouse CDC DELETE event for order_id=9002",
            lambda: int(
                ch.query_scalar(
                    f"SELECT count() FROM retail_cdc.raw_orders_cdc "
                    f"WHERE order_id = 9002 AND _op = 'd' AND _is_deleted = 1 "
                    f"AND _source_lsn >= {pre_del_lsn} AND _version > {prev_ver_9002}"
                )
            )
            >= 1,
            timeout_s=30.0,
            poll_s=0.1,
        )
        delete_latency_ms = round((time.perf_counter() - t_delete_commit) * 1000.0, 1)
        print(f"[PASS] Live DELETE (order_id=9002 soft-deleted _is_deleted=1) arrived in ClickHouse in {delete_latency_ms} ms")

        print("\n" + "=" * 78)
        print("STEP 4: Execute dbt build & source freshness inside Docker & verify marts")
        print("=" * 78, flush=True)
        dbt_cmd = ["docker", "compose", "-p", COMPOSE_PROJECT, "run", "--rm", "dbt", "build"]
        dbt_proc = subprocess.run(
            dbt_cmd,
            cwd=str(REPO_ROOT),
            check=False,
            text=True,
        )
        if dbt_proc.returncode != 0:
            raise RuntimeError(f"dbt build failed with exit code {dbt_proc.returncode}")

        fresh_cmd = ["docker", "compose", "-p", COMPOSE_PROJECT, "run", "--rm", "dbt", "source", "freshness"]
        fresh_proc = subprocess.run(
            fresh_cmd,
            cwd=str(REPO_ROOT),
            check=False,
            text=True,
        )
        if fresh_proc.returncode != 0:
            raise RuntimeError(f"dbt source freshness failed with exit code {fresh_proc.returncode}")

        # Verify stg_orders reflects INSERT+UPDATE and excludes DELETE
        ord_9001 = ch.query_json_rows(
            "SELECT order_id, status, toFloat64(total_amount) AS total_amount "
            "FROM retail_mart.stg_orders WHERE order_id = 9001"
        )
        assert len(ord_9001) == 1, f"Expected 1 row for order_id=9001 in stg_orders, got {ord_9001}"
        assert ord_9001[0]["status"] == "PAID", f"Expected status PAID, got {ord_9001[0]}"
        assert abs(float(ord_9001[0]["total_amount"]) - 249.95) < 0.001, f"Expected 249.95, got {ord_9001[0]}"

        ord_9002_cnt = int(
            ch.query_scalar("SELECT count() FROM retail_mart.stg_orders WHERE order_id = 9002")
        )
        assert ord_9002_cnt == 0, f"Expected deleted order_id=9002 to be absent in stg_orders, got {ord_9002_cnt}"

        # Verify mart_customer_ltv reflects updated customer 1 spend & GOLD tier
        cust_1_ltv = ch.query_json_rows(
            "SELECT customer_id, lifetime_orders, toFloat64(total_spend) AS total_spend, loyalty_tier "
            "FROM retail_mart.mart_customer_ltv WHERE customer_id = 1"
        )
        assert len(cust_1_ltv) == 1, f"Missing customer_id=1 in mart_customer_ltv: {cust_1_ltv}"
        assert int(cust_1_ltv[0]["lifetime_orders"]) == 3, f"Expected 3 orders for customer 1, got {cust_1_ltv[0]}"
        assert abs(float(cust_1_ltv[0]["total_spend"]) - 1585.45) < 0.01, f"Unexpected spend: {cust_1_ltv[0]}"
        assert cust_1_ltv[0]["loyalty_tier"] == "GOLD", f"Expected GOLD tier, got {cust_1_ltv[0]}"

        # Verify mart_realtime_sales_hourly GMV equals PostgreSQL OLTP GMV
        with pg_conn.cursor() as cur:
            cur.execute("SELECT COUNT(*), COALESCE(SUM(total_amount), 0)::float8 FROM public.orders")
            pg_orders_cnt, pg_gmv = cur.fetchone()
        mart_gmv = float(
            ch.query_scalar(
                "SELECT toFloat64(coalesce(sum(gross_revenue), 0)) FROM retail_mart.mart_realtime_sales_hourly"
            )
        )
        assert abs(float(pg_gmv) - mart_gmv) < 0.01, f"GMV mismatch: PG={pg_gmv}, Mart={mart_gmv}"
        print(
            f"[PASS] dbt models verified: order 9001=PAID/$249.95, order 9002=ABSENT, "
            f"customer 1 LTV=${cust_1_ltv[0]['total_spend']:.2f} ({cust_1_ltv[0]['loyalty_tier']}), "
            f"GMV parity PG=${float(pg_gmv):.2f} == Mart=${mart_gmv:.2f} ({pg_orders_cnt} orders)"
        )

        print("\n" + "=" * 78)
        print("STEP 5: Run Live YAML Data Contracts Validator (OLTP <-> OLAP)")
        print("=" * 78, flush=True)
        val_cmd = [
            sys.executable,
            "-m",
            "src.contracts.validator",
            "--contract-dir",
            "contracts",
            "--mode",
            "live",
        ]
        val_proc = subprocess.run(val_cmd, cwd=str(REPO_ROOT), check=False, text=True)
        if val_proc.returncode != 0:
            raise RuntimeError(f"Live data contracts validator failed with exit code {val_proc.returncode}")

        summary = {
            "status": "PASS",
            "cdc_latency_ms": {
                "insert": insert_latency_ms,
                "update": update_latency_ms,
                "delete": delete_latency_ms,
            },
            "active_orders_oltp": int(pg_orders_cnt),
            "gmv_parity_usd": round(mart_gmv, 2),
            "customer_1_ltv": cust_1_ltv[0],
        }
        print("\n" + "=" * 78)
        print("END-TO-END LIVE VERIFICATION SUMMARY")
        print("=" * 78)
        print(json.dumps(summary, indent=2))
        return 0
    finally:
        pg_conn.close()


if __name__ == "__main__":
    raise SystemExit(main())
