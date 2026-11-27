#!/usr/bin/env python3
"""Live Zero-Downtime Schema Evolution Drill (PostgreSQL 16 -> Debezium -> Redpanda -> ClickHouse -> dbt).

Proves end-to-end backward-compatible ``ADD COLUMN`` schema evolution on a live CDC stack
WITHOUT restarting PostgreSQL, Redpanda, or Debezium Connect, following production bottom-up order:

1. Verify baseline CDC stack health, Debezium connector RUNNING, and record active walsender PID.
2. Lint the expand DDL with the AST-based Zero-Downtime DDL Linter (ZD001-ZD007: 0 findings).
3. Evolve ClickHouse sink bottom-up BEFORE source writes:
   - Metadata-only ``ALTER TABLE retail_cdc.raw_orders_cdc ADD COLUMN IF NOT EXISTS sales_channel Nullable(String)``
   - Recreate ``retail_cdc.kafka_orders`` and ``retail_cdc.mv_orders_cdc`` with ``sales_channel``
     while preserving consumer group ``ch_retail_cdc_orders_v1`` (Redpanda retains offsets, zero loss).
4. Apply zero-downtime ``ALTER TABLE public.orders ADD COLUMN IF NOT EXISTS sales_channel VARCHAR(32) DEFAULT 'web'``
   on live ``pg-oltp`` (ZERO Debezium restart!).
5. Run live LSN-fenced ``INSERT`` (``order_id=9501``, ``sales_channel='mobile_app'``) and ``UPDATE``
   (``sales_channel='partner_api'``), measure real end-to-end propagation latency in ClickHouse,
   confirm historical orders safely synthesize ``NULL``, verify zero walsender/Debezium restarts,
   and prove ``dbt build`` still passes 42/42 (0 errors).
6. Clean up synthetic test row ``order_id=9501`` and confirm clean live state.
"""

from __future__ import annotations

import json
import os
import re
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
from src.linter.zero_downtime_linter import lint_sql_text  # noqa: E402

CONNECTOR_NAME = "retail-pg-cdc-connector"
SLOT_NAME = "retail_cdc_slot"
COMPOSE_PROJECT = os.getenv("COMPOSE_PROJECT_NAME", "dataops_cdc")
TEST_ORDER_ID = 9501

EXPAND_DDL = """SET lock_timeout = '3s';
ALTER TABLE public.orders ADD COLUMN IF NOT EXISTS sales_channel VARCHAR(32) DEFAULT 'web';
"""

CH_ALTER_RAW_ORDERS = """
ALTER TABLE retail_cdc.raw_orders_cdc
ADD COLUMN IF NOT EXISTS sales_channel Nullable(String)
"""

CH_DROP_MV_ORDERS = "DROP VIEW IF EXISTS retail_cdc.mv_orders_cdc SYNC"
CH_DROP_KAFKA_ORDERS = "DROP TABLE IF EXISTS retail_cdc.kafka_orders SYNC"

CH_CREATE_KAFKA_ORDERS_EVOLVED = """
CREATE TABLE retail_cdc.kafka_orders
(
    order_id Int64,
    customer_id Int64,
    status String,
    currency String,
    total_amount Decimal(12, 2),
    order_ts String,
    updated_at String,
    sales_channel Nullable(String),
    __op String,
    __deleted String,
    __source_ts_ms Nullable(UInt64),
    __source_lsn Nullable(UInt64)
)
ENGINE = Kafka
SETTINGS
    kafka_broker_list = 'redpanda:9092',
    kafka_topic_list = 'retail_cdc.public.orders',
    kafka_group_name = 'ch_retail_cdc_orders_v1',
    kafka_format = 'JSONEachRow',
    kafka_num_consumers = 1,
    kafka_skip_broken_messages = 10,
    kafka_poll_timeout_ms = 500,
    kafka_flush_interval_ms = 500
"""

CH_CREATE_MV_ORDERS_EVOLVED = """
CREATE MATERIALIZED VIEW retail_cdc.mv_orders_cdc
TO retail_cdc.raw_orders_cdc
AS
SELECT
    order_id,
    customer_id,
    status,
    currency,
    total_amount,
    parseDateTime64BestEffort(order_ts, 6, 'UTC') AS order_ts,
    parseDateTime64BestEffort(updated_at, 6, 'UTC') AS updated_at,
    if(__op = '', 'r', __op) AS _op,
    if(__deleted = 'true' OR __op = 'd', toUInt8(1), toUInt8(0)) AS _is_deleted,
    toUInt64(coalesce(__source_ts_ms, 0)) AS _source_ts_ms,
    toUInt64(coalesce(__source_lsn, 0)) AS _source_lsn,
    if(
        __op = 'r' OR __op = '',
        toUInt64(coalesce(__source_lsn, 0)),
        bitShiftLeft(toUInt64(1), 62) + if(
            coalesce(__source_lsn, 0) > 0,
            toUInt64(coalesce(__source_lsn, 0)),
            toUInt64(coalesce(__source_ts_ms, 0))
        )
    ) AS _version,
    now64(3) AS _ingested_at,
    sales_channel
FROM retail_cdc.kafka_orders
"""


def _wait_until(description: str, predicate, timeout_s: float = 45.0, poll_s: float = 0.1) -> Any:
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


def _ch_execute(ch: ClickHouseHttpClient, sql: str) -> str:
    resp = requests.post(
        f"{ch.base_url}/",
        headers=ch._auth_headers(),
        data=sql.strip().rstrip(";").encode("utf-8"),
        timeout=ch.timeout,
    )
    if resp.status_code != 200:
        raise RuntimeError(f"ClickHouse DDL HTTP {resp.status_code}: {resp.text.strip()}")
    return resp.text.strip()


def _pg_current_lsn(pg_conn: Any) -> int:
    with pg_conn.cursor() as cur:
        cur.execute("SELECT (pg_current_wal_lsn() - '0/0'::pg_lsn)::bigint")
        return int(cur.fetchone()[0])


def _ch_max_version(ch: ClickHouseHttpClient, raw_table: str, pk_col: str, pk_val: int) -> int:
    val = ch.query_scalar(
        f"SELECT coalesce(max(_version), toUInt64(0)) FROM {raw_table} WHERE {pk_col} = {pk_val}"
    )
    return int(val or 0)


def _check_debezium_running(debezium_url: str) -> dict[str, Any]:
    resp = requests.get(f"{debezium_url}/connectors/{CONNECTOR_NAME}/status", timeout=10)
    if resp.status_code != 200:
        raise RuntimeError(
            f"Debezium connector '{CONNECTOR_NAME}' not healthy (HTTP {resp.status_code}): {resp.text}. "
            "Run scripts/verify_e2e_realtime_cdc.py first to register the baseline connector."
        )
    payload = resp.json()
    conn_state = payload.get("connector", {}).get("state")
    tasks = payload.get("tasks") or []
    if conn_state != "RUNNING" or not tasks or not all(t.get("state") == "RUNNING" for t in tasks):
        raise RuntimeError(f"Debezium connector '{CONNECTOR_NAME}' is not RUNNING: {payload}")
    return payload


def _get_replication_slot_state(pg_conn: Any) -> tuple[bool, int]:
    with pg_conn.cursor() as cur:
        cur.execute(
            "SELECT active, active_pid FROM pg_replication_slots WHERE slot_name = %s",
            (SLOT_NAME,),
        )
        row = cur.fetchone()
    if row is None or not row[0] or row[1] is None:
        raise RuntimeError(f"PostgreSQL replication slot '{SLOT_NAME}' is not active: {row}")
    return bool(row[0]), int(row[1])


def _run_dbt_command(args: list[str]) -> tuple[int, str]:
    cmd = ["docker", "compose", "-p", COMPOSE_PROJECT, "run", "--rm", "dbt", *args]
    proc = subprocess.run(
        cmd,
        cwd=str(REPO_ROOT),
        check=False,
        capture_output=True,
        text=True,
    )
    combined = (proc.stdout or "") + ("\n" + proc.stderr if proc.stderr else "")
    if combined.strip():
        print(combined.strip())
    return proc.returncode, combined


def main() -> int:
    load_dotenv(REPO_ROOT / ".env", override=False)

    pg_host = os.getenv("PG_HOST", "127.0.0.1")
    pg_port = int(os.getenv("PG_HOST_PORT", "25432"))
    pg_db = os.getenv("PG_DB", "retail_oltp")
    pg_admin_user = os.getenv("PG_ADMIN_USER", "retail_admin")

    debezium_url = f"http://127.0.0.1:{os.getenv('DEBEZIUM_PORT', '28083')}"
    ch_url = (
        f"http://{os.getenv('CLICKHOUSE_HOST_EXTERNAL', '127.0.0.1')}:"
        f"{os.getenv('CLICKHOUSE_HTTP_PORT', '28123')}"
    )
    ch = ClickHouseHttpClient(
        base_url=ch_url,
        user=os.getenv("CLICKHOUSE_USER", "analytics"),
        password=os.getenv("CLICKHOUSE_PASSWORD", "CHANGE_ME_LOCAL_CH_PWD"),
    )

    pg_conn = psycopg2.connect(
        host=pg_host,
        port=pg_port,
        dbname=pg_db,
        user=pg_admin_user,
        password=os.getenv("PG_ADMIN_PASSWORD", "CHANGE_ME_LOCAL_PG_PWD"),
    )
    pg_conn.autocommit = False

    try:
        print("=" * 78)
        print("STEP 1: Verify baseline CDC stack & Debezium connector RUNNING")
        print("=" * 78)
        deb_before = _check_debezium_running(debezium_url)
        slot_active, walsender_pid_before = _get_replication_slot_state(pg_conn)
        baseline_ch_orders = int(ch.query_scalar("SELECT count() FROM retail_cdc.raw_orders_cdc"))
        assert baseline_ch_orders >= 8, (
            f"Expected >= 8 baseline rows in retail_cdc.raw_orders_cdc, found {baseline_ch_orders}"
        )
        print(
            f"[PASS] Connector '{CONNECTOR_NAME}' RUNNING (worker={deb_before['connector'].get('worker_id')}), "
            f"PG slot '{SLOT_NAME}' active={slot_active} (walsender_pid={walsender_pid_before}), "
            f"ClickHouse raw_orders_cdc rows={baseline_ch_orders}"
        )

        print("\n" + "=" * 78)
        print("STEP 2: Lint expand DDL with Zero-Downtime Linter (ZD001-ZD007)")
        print("=" * 78)
        findings = lint_sql_text(EXPAND_DDL, file_path="schema_evolution_expand.sql")
        assert findings == [], f"Zero-downtime linter rejected expand DDL: {findings}"
        print("[PASS] Zero-Downtime DDL Linter (ZD001-ZD007): 0 findings on expand DDL:")
        for line in EXPAND_DDL.strip().splitlines():
            print(f"       {line}")

        print("\n" + "=" * 78)
        print("STEP 3: Evolve ClickHouse sink bottom-up (ReplacingMergeTree + Kafka + MV)")
        print("=" * 78)
        t_ch_start = time.perf_counter()
        _ch_execute(ch, CH_ALTER_RAW_ORDERS)
        _ch_execute(ch, CH_DROP_MV_ORDERS)
        _ch_execute(ch, CH_DROP_KAFKA_ORDERS)
        _ch_execute(ch, CH_CREATE_KAFKA_ORDERS_EVOLVED)
        _ch_execute(ch, CH_CREATE_MV_ORDERS_EVOLVED)
        ch_evolution_ms = round((time.perf_counter() - t_ch_start) * 1000.0, 1)

        ch_col_type = ch.query_scalar(
            "SELECT type FROM system.columns "
            "WHERE database = 'retail_cdc' AND table = 'raw_orders_cdc' AND name = 'sales_channel'"
        )
        assert ch_col_type == "Nullable(String)", f"Unexpected ClickHouse column type: {ch_col_type}"
        kafka_col_type = ch.query_scalar(
            "SELECT type FROM system.columns "
            "WHERE database = 'retail_cdc' AND table = 'kafka_orders' AND name = 'sales_channel'"
        )
        assert kafka_col_type == "Nullable(String)", f"Unexpected Kafka table column type: {kafka_col_type}"
        print(
            f"[PASS] ClickHouse sink evolved in {ch_evolution_ms} ms "
            "(raw_orders_cdc.sales_channel=Nullable(String), kafka_orders + mv_orders_cdc recreated "
            "preserving group 'ch_retail_cdc_orders_v1')"
        )

        print("\n" + "=" * 78)
        print("STEP 4: Apply zero-downtime ADD COLUMN on live PostgreSQL 16 (ZERO Debezium restart)")
        print("=" * 78)
        t_pg_ddl = time.perf_counter()
        with pg_conn.cursor() as cur:
            cur.execute("SET lock_timeout = '3s'")
            cur.execute(
                "ALTER TABLE public.orders ADD COLUMN IF NOT EXISTS sales_channel VARCHAR(32) DEFAULT 'web'"
            )
        pg_conn.commit()
        pg_ddl_ms = round((time.perf_counter() - t_pg_ddl) * 1000.0, 1)

        with pg_conn.cursor() as cur:
            cur.execute(
                """
                SELECT data_type, column_default
                FROM information_schema.columns
                WHERE table_schema = 'public' AND table_name = 'orders' AND column_name = 'sales_channel'
                """
            )
            pg_col_meta = cur.fetchone()
        assert pg_col_meta is not None, "Column public.orders.sales_channel not found after ALTER TABLE"
        _check_debezium_running(debezium_url)
        _, walsender_pid_after_ddl = _get_replication_slot_state(pg_conn)
        assert walsender_pid_after_ddl == walsender_pid_before, (
            f"Expected unchanged walsender PID {walsender_pid_before}, got {walsender_pid_after_ddl}"
        )
        print(
            f"[PASS] PostgreSQL metadata-only ADD COLUMN completed in {pg_ddl_ms} ms "
            f"(type={pg_col_meta[0]}, default={pg_col_meta[1]}, walsender_pid={walsender_pid_after_ddl} UNCHANGED)"
        )

        print("\n" + "=" * 78)
        print("STEP 5: Live post-evolution INSERT & UPDATE + historical NULL check + dbt build")
        print("=" * 78)
        # Idempotent pre-cleanup if order_id=9501 exists from a previously interrupted run
        pre_clean_lsn = _pg_current_lsn(pg_conn)
        prev_ver_9501 = _ch_max_version(ch, "retail_cdc.raw_orders_cdc", "order_id", TEST_ORDER_ID)
        with pg_conn.cursor() as cur:
            cur.execute("DELETE FROM public.orders WHERE order_id = %s", (TEST_ORDER_ID,))
            pre_deleted = cur.rowcount
        pg_conn.commit()
        if pre_deleted > 0:
            _wait_until(
                f"ClickHouse pre-cleanup DELETE for order_id={TEST_ORDER_ID}",
                lambda: int(
                    ch.query_scalar(
                        f"SELECT count() FROM retail_cdc.raw_orders_cdc "
                        f"WHERE order_id = {TEST_ORDER_ID} AND _op = 'd' AND _is_deleted = 1 "
                        f"AND _source_lsn >= {pre_clean_lsn} AND _version > {prev_ver_9501}"
                    )
                )
                >= 1,
                timeout_s=30.0,
                poll_s=0.1,
            )

        # 5a. Live INSERT with new sales_channel='mobile_app'
        pre_ins_lsn = _pg_current_lsn(pg_conn)
        prev_ver_9501 = _ch_max_version(ch, "retail_cdc.raw_orders_cdc", "order_id", TEST_ORDER_ID)
        with pg_conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO public.orders
                    (order_id, customer_id, status, currency, total_amount, order_ts, updated_at, sales_channel)
                VALUES
                    (%s, 1, 'PENDING', 'USD', 149.00, NOW(), NOW(), 'mobile_app')
                """,
                (TEST_ORDER_ID,),
            )
        pg_conn.commit()
        t_ins_commit = time.perf_counter()

        _wait_until(
            f"ClickHouse post-evolution INSERT for order_id={TEST_ORDER_ID} (sales_channel='mobile_app')",
            lambda: int(
                ch.query_scalar(
                    f"SELECT count() FROM retail_cdc.raw_orders_cdc "
                    f"WHERE order_id = {TEST_ORDER_ID} AND _op = 'c' AND sales_channel = 'mobile_app' "
                    f"AND _source_lsn >= {pre_ins_lsn} AND _version > {prev_ver_9501}"
                )
            )
            >= 1,
            timeout_s=45.0,
            poll_s=0.1,
        )
        insert_evolution_latency_ms = round((time.perf_counter() - t_ins_commit) * 1000.0, 1)
        print(
            f"[PASS] Live post-evolution INSERT (order_id={TEST_ORDER_ID}, sales_channel='mobile_app') "
            f"arrived in ClickHouse in {insert_evolution_latency_ms} ms"
        )

        # 5b. Live UPDATE modifying sales_channel -> 'partner_api'
        pre_upd_lsn = _pg_current_lsn(pg_conn)
        prev_ver_9501 = _ch_max_version(ch, "retail_cdc.raw_orders_cdc", "order_id", TEST_ORDER_ID)
        with pg_conn.cursor() as cur:
            cur.execute(
                """
                UPDATE public.orders
                SET status = 'PAID', sales_channel = 'partner_api', updated_at = NOW()
                WHERE order_id = %s
                """,
                (TEST_ORDER_ID,),
            )
        pg_conn.commit()
        t_upd_commit = time.perf_counter()

        _wait_until(
            f"ClickHouse post-evolution UPDATE for order_id={TEST_ORDER_ID} (sales_channel='partner_api')",
            lambda: int(
                ch.query_scalar(
                    f"SELECT count() FROM retail_cdc.raw_orders_cdc "
                    f"WHERE order_id = {TEST_ORDER_ID} AND _op = 'u' AND status = 'PAID' "
                    f"AND sales_channel = 'partner_api' "
                    f"AND _source_lsn >= {pre_upd_lsn} AND _version > {prev_ver_9501}"
                )
            )
            >= 1,
            timeout_s=45.0,
            poll_s=0.1,
        )
        update_evolution_latency_ms = round((time.perf_counter() - t_upd_commit) * 1000.0, 1)
        print(
            f"[PASS] Live post-evolution UPDATE (order_id={TEST_ORDER_ID}, sales_channel='partner_api') "
            f"arrived in ClickHouse in {update_evolution_latency_ms} ms"
        )

        # 5c. Verify resolved latest state + historical orders read NULL + zero Debezium restart
        latest_row = ch.query_json_rows(
            f"SELECT order_id, status, sales_channel, _op, _version "
            f"FROM retail_cdc.raw_orders_cdc WHERE order_id = {TEST_ORDER_ID} "
            f"ORDER BY _version DESC, _ingested_at DESC LIMIT 1"
        )[0]
        assert latest_row["sales_channel"] == "partner_api", f"Expected partner_api, got {latest_row}"
        assert latest_row["status"] == "PAID", f"Expected PAID, got {latest_row}"

        hist_check = ch.query_json_rows(
            """
            SELECT count() AS total_hist, countIf(isNull(sales_channel)) AS null_hist
            FROM (
                SELECT
                    order_id,
                    sales_channel,
                    row_number() OVER (
                        PARTITION BY order_id
                        ORDER BY _version DESC, _ingested_at DESC
                    ) AS _rn
                FROM retail_cdc.raw_orders_cdc
                WHERE order_id BETWEEN 1001 AND 1008
            )
            WHERE _rn = 1
            """
        )[0]
        total_hist = int(hist_check["total_hist"])
        null_hist = int(hist_check["null_hist"])
        assert total_hist == 8 and null_hist == 8, (
            f"Expected 8/8 historical orders to synthesize NULL sales_channel, got {hist_check}"
        )

        _check_debezium_running(debezium_url)
        _, walsender_pid_after_dml = _get_replication_slot_state(pg_conn)
        assert walsender_pid_after_dml == walsender_pid_before, (
            f"Expected unchanged walsender PID {walsender_pid_before}, got {walsender_pid_after_dml}"
        )
        print(
            f"[PASS] Latest order_id={TEST_ORDER_ID} resolved to sales_channel='partner_api'; "
            f"historical seed orders (1001..1008) safely read NULL ({null_hist}/{total_hist}); "
            f"ZERO restarts confirmed (walsender_pid={walsender_pid_after_dml})"
        )

        # 5d. Prove dbt build STILL PASSES 42/42 (0 errors) after live schema evolution
        print("\n--- Running dbt build against evolved ClickHouse CDC schema ---", flush=True)
        dbt_rc, dbt_out = _run_dbt_command(["build"])
        if dbt_rc != 0:
            raise RuntimeError(f"dbt build failed after schema evolution with exit code {dbt_rc}")
        dbt_summary_match = re.search(
            r"Done\.\s+PASS=(\d+)\s+WARN=(\d+)\s+ERROR=(\d+)\s+SKIP=(\d+)(?:\s+NO-OP=\d+)?\s+TOTAL=(\d+)",
            dbt_out,
        )
        assert dbt_summary_match is not None, "Could not parse dbt build Done summary line."
        dbt_pass = int(dbt_summary_match.group(1))
        dbt_err = int(dbt_summary_match.group(3))
        dbt_total = int(dbt_summary_match.group(5))
        assert dbt_pass == 42 and dbt_err == 0 and dbt_total == 42, (
            f"Expected dbt build PASS=42 ERROR=0 TOTAL=42, got {dbt_summary_match.group(0)}"
        )
        stg_9501_cnt = int(
            ch.query_scalar(f"SELECT count() FROM retail_mart.stg_orders WHERE order_id = {TEST_ORDER_ID}")
        )
        assert stg_9501_cnt == 1, f"Expected order_id={TEST_ORDER_ID} in stg_orders, got {stg_9501_cnt}"
        print(f"[PASS] dbt build passed after live schema evolution: {dbt_summary_match.group(0)}")

        print("\n" + "=" * 78)
        print(f"STEP 6: Clean up synthetic test row order_id={TEST_ORDER_ID} & verify clean stack")
        print("=" * 78, flush=True)
        pre_del_lsn = _pg_current_lsn(pg_conn)
        prev_ver_9501 = _ch_max_version(ch, "retail_cdc.raw_orders_cdc", "order_id", TEST_ORDER_ID)
        with pg_conn.cursor() as cur:
            cur.execute("DELETE FROM public.orders WHERE order_id = %s", (TEST_ORDER_ID,))
            assert cur.rowcount == 1, f"Expected 1 deleted row for order_id={TEST_ORDER_ID}, got {cur.rowcount}"
        pg_conn.commit()
        t_del_commit = time.perf_counter()

        _wait_until(
            f"ClickHouse cleanup DELETE for order_id={TEST_ORDER_ID}",
            lambda: int(
                ch.query_scalar(
                    f"SELECT count() FROM retail_cdc.raw_orders_cdc "
                    f"WHERE order_id = {TEST_ORDER_ID} AND _op = 'd' AND _is_deleted = 1 "
                    f"AND _source_lsn >= {pre_del_lsn} AND _version > {prev_ver_9501}"
                )
            )
            >= 1,
            timeout_s=30.0,
            poll_s=0.1,
        )
        delete_cleanup_latency_ms = round((time.perf_counter() - t_del_commit) * 1000.0, 1)

        stg_after_clean = int(
            ch.query_scalar(f"SELECT count() FROM retail_mart.stg_orders WHERE order_id = {TEST_ORDER_ID}")
        )
        assert stg_after_clean == 0, f"Expected 0 rows for order_id={TEST_ORDER_ID} in stg_orders after cleanup"

        # Refresh materialized marts so live OLTP <-> OLAP GMV parity remains spotless after cleanup
        mart_rc, _ = _run_dbt_command(["run", "--select", "path:models/marts"])
        if mart_rc != 0:
            raise RuntimeError(f"Post-cleanup dbt mart refresh failed with exit code {mart_rc}")
        print(
            f"[PASS] Cleaned up order_id={TEST_ORDER_ID} (CDC delete arrived in {delete_cleanup_latency_ms} ms, "
            "stg_orders=0, marts refreshed)"
        )

        summary = {
            "status": "PASS",
            "zero_restarts_verified": {
                "connector_name": CONNECTOR_NAME,
                "slot_name": SLOT_NAME,
                "walsender_pid_before": walsender_pid_before,
                "walsender_pid_after": walsender_pid_after_dml,
                "unchanged": walsender_pid_before == walsender_pid_after_dml,
            },
            "linter_findings_on_expand_ddl": 0,
            "clickhouse_sink_evolution_ms": ch_evolution_ms,
            "postgres_metadata_ddl_ms": pg_ddl_ms,
            "live_cdc_evolution_latency_ms": {
                "insert_mobile_app": insert_evolution_latency_ms,
                "update_partner_api": update_evolution_latency_ms,
                "delete_cleanup": delete_cleanup_latency_ms,
            },
            "historical_orders_null_verified": f"{null_hist}/{total_hist}",
            "dbt_build_result": dbt_summary_match.group(0),
        }
        print("\n" + "=" * 78)
        print("LIVE ZERO-DOWNTIME SCHEMA EVOLUTION DRILL SUMMARY")
        print("=" * 78)
        print(json.dumps(summary, indent=2))
        return 0
    finally:
        pg_conn.close()


if __name__ == "__main__":
    raise SystemExit(main())
