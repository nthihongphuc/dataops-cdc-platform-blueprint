# DataOps & Real-Time CDC Platform Blueprint

[![DataOps CI](https://github.com/nthihongphuc/dataops-cdc-platform-blueprint/actions/workflows/dataops-ci.yml/badge.svg)](https://github.com/nthihongphuc/dataops-cdc-platform-blueprint/actions/workflows/dataops-ci.yml)
[![PostgreSQL 16](https://img.shields.io/badge/PostgreSQL-16-4169E1?style=flat-square&logo=postgresql&logoColor=white)](docker-compose.yml)
[![Debezium 2.7](https://img.shields.io/badge/Debezium-2.7.3-00A8E8?style=flat-square)](debezium/connectors/pg_retail_connector.json)
[![Redpanda 24.2](https://img.shields.io/badge/Redpanda-24.2-E24329?style=flat-square)](docker-compose.yml)
[![ClickHouse 24.8](https://img.shields.io/badge/ClickHouse-24.8-FFCC01?style=flat-square&logo=clickhouse&logoColor=black)](clickhouse/init/01_cdc_pipeline.sql)
[![dbt-clickhouse 1.8](https://img.shields.io/badge/dbt--clickhouse-1.8.5-FF694B?style=flat-square&logo=dbt&logoColor=white)](dbt_project/dbt_project.yml)
![Python 3.11+](https://img.shields.io/badge/Python-3.11%2B-3776AB?style=flat-square&logo=python&logoColor=white)
![Docker](https://img.shields.io/badge/Docker-Compose-2496ED?style=flat-square&logo=docker&logoColor=white)
[![License: MIT](https://img.shields.io/badge/License-MIT-2EA44F?style=flat-square)](./LICENSE)

[Architecture](#architecture-overview) • [Four Pillars](#four-integrated-pillars) • [Verification](#live-verification-evidence-measured-end-to-end-run) • [Quickstart](#quick-start) • [License](#license)

> Production-grade **Database CI/CD, Real-Time Logical CDC, `dbt-clickhouse` Analytical Engineering, and Declarative YAML Data Contracts** running end-to-end on Docker Compose.

---

## Architecture Overview

```mermaid
flowchart LR
    subgraph P1["Pillar 1 — DataOps & Database CI/CD"]
        LINT["AST Zero-Downtime Linter<br/>(sqlglot ZD001-ZD007)"]
        LIQ["Liquibase 4.29<br/>(Versioned SQL + Rollbacks)"]
        GHA["GitHub Actions CI"]
        GHA --> LINT
        LINT --> LIQ
    end

    subgraph P2["Pillar 2 — Real-Time Logical CDC"]
        PG["PostgreSQL 16 OLTP<br/>(wal_level=logical,<br/>REPLICA IDENTITY FULL)"]
        DEB["Debezium Connect 2.7.3<br/>(pgoutput + ExtractNewRecordState)"]
        RP["Redpanda 24.2<br/>(Kafka-Compatible Broker)"]
        CHRAW["ClickHouse 24.8<br/>(Kafka Engine -> MV -><br/>ReplacingMergeTree)"]
        LIQ --> PG
        PG -->|"WAL Stream"| DEB
        DEB -->|"Flat JSONEachRow"| RP
        RP -->|"Sub-second Flush"| CHRAW
    end

    subgraph P3["Pillar 3 — Analytics Engineering"]
        DBT["dbt-clickhouse 1.8<br/>(4 Staging Views + 2 Marts<br/>+ 36 Data Tests)"]
        CHRAW --> DBT
    end

    subgraph P4["Pillar 4 — Data Contracts & Parity"]
        CON["YAML Data Contracts Validator<br/>(Schema, SLA, Uniqueness,<br/>OLTP <-> OLAP GMV Parity)"]
        PG -.->|"OLTP Truth"| CON
        DBT -.->|"OLAP Serving"| CON
    end
```

---

## Four Integrated Pillars

### Pillar 1 — Database CI/CD & Zero-Downtime PostgreSQL DDL Linter
- **Liquibase 4.29 Migrations** ([`migrations/changelog-master.xml`](migrations/changelog-master.xml)):
  - `001_create_retail_oltp.sql`: Creates `customers`, `products`, `orders`, `order_items`, configures `REPLICA IDENTITY FULL` on every CDC table, creates the explicit `retail_cdc_pub` publication, and grants least-privilege `SELECT` to `debezium_cdc`.
  - `002_seed_initial_data.sql`: Idempotent retail seed dataset with sequence sync (`setval`).
  - `003_add_indexes_concurrently.sql`: Uses `runInTransaction:false` and `CREATE INDEX CONCURRENTLY` to prevent write-blocking locks.
  - `004_add_status_check_not_valid.sql`: Enforces domain constraints via `ADD CONSTRAINT ... NOT VALID` followed by non-blocking `VALIDATE CONSTRAINT`.
  - Every changeset sets `SET lock_timeout = '3s';` and provides explicit `--rollback` SQL.
- **AST-Based Zero-Downtime Linter** ([`src/linter/zero_downtime_linter.py`](src/linter/zero_downtime_linter.py)):
  - Uses `sqlglot` (PostgreSQL dialect) AST inspection to fail CI on dangerous locking migrations:
    - `ZD001`: `CREATE INDEX` / `DROP INDEX` without `CONCURRENTLY`
    - `ZD002`: `ALTER TABLE ... ALTER COLUMN ... TYPE` (full table rewrite under `ACCESS EXCLUSIVE`)
    - `ZD003`: `ALTER TABLE ... ADD CONSTRAINT ... CHECK/FOREIGN KEY` without `NOT VALID`
    - `ZD004`: `DROP TABLE` / `DROP COLUMN` without `-- lint-ignore: ZD004` deprecation approval
    - `ZD005`: `ALTER COLUMN ... SET NOT NULL` without safe `CHECK (...) NOT VALID` gate
    - `ZD006`: DDL migration missing `SET lock_timeout` guardrail
    - `ZD007`: Explicit blocking `LOCK TABLE` (`ACCESS EXCLUSIVE` / `EXCLUSIVE` / `SHARE` / `SHARE ROW EXCLUSIVE`) or `ALTER TABLE ... ADD COLUMN` with volatile `DEFAULT` (`random()`, `clock_timestamp()`, `gen_random_uuid()`, `uuid_generate_v4()`, `nextval(...)`, `SERIAL`) that triggers a full table rewrite even in PostgreSQL 11+ (supports opt-in `-- lint-ignore: ZD007` override)
- **GitHub Actions CI** ([`.github/workflows/dataops-ci.yml`](.github/workflows/dataops-ci.yml)): Runs the Zero-Downtime Linter, offline YAML Data Contract schema validation, and the full `pytest` suite on every push and PR.

### Pillar 2 — Real-Time CDC Streaming (`PostgreSQL 16 -> Debezium -> Redpanda -> ClickHouse`)
- **Least-Privilege Logical Replication**: [`postgres/init/01_init_cdc_user.sh`](postgres/init/01_init_cdc_user.sh) creates a non-superuser `debezium_cdc` role with `LOGIN REPLICATION` + `SELECT` only (publication pre-created by Liquibase with `publication.autocreate.mode=disabled`).
- **Debezium SMT Unwrapping** ([`debezium/connectors/pg_retail_connector.json`](debezium/connectors/pg_retail_connector.json)): Applies `ExtractNewRecordState` (`delete.handling.mode=rewrite`, `drop.tombstones=true`, `add.fields=op,source.ts_ms,source.lsn`, `decimal.handling.mode=string`) so ClickHouse ingests clean flat `JSONEachRow` records with penny-exact `Decimal(12, 2)` precision.
- **Monotonic Version Ordering in ClickHouse** ([`clickhouse/init/01_cdc_pipeline.sql`](clickhouse/init/01_cdc_pipeline.sql)):
  - Each tracked table (`customers`, `products`, `orders`, `order_items`) has a `Kafka` engine consumer (`kafka_skip_broken_messages=10`, `kafka_flush_interval_ms=500`), a `MaterializedView`, and a `ReplacingMergeTree(_version)` raw CDC table.
  - `_version` uses `bitShiftLeft(toUInt64(1), 62) + coalesce(__source_lsn, __source_ts_ms)` for live WAL events (`c`/`u`/`d`) vs raw LSN for snapshot rows (`r`), guaranteeing live mutations strictly outrank snapshot rows and intra-millisecond WAL sequences stay strictly ordered.
- **Live Zero-Downtime Schema Evolution Drill** ([`scripts/drill_schema_evolution.py`](scripts/drill_schema_evolution.py)):
  - Automates production bottom-up `ADD COLUMN` evolution (`sales_channel`) across PostgreSQL 16 → Debezium → Redpanda → ClickHouse → `dbt-clickhouse` with **zero restarts** of PostgreSQL, Redpanda, or Debezium Connect:
    1. Lints expand DDL against `ZD001`–`ZD007` (proving constant `DEFAULT 'web'` passes while volatile defaults fail `ZD007`).
    2. Evolves ClickHouse bottom-up first: metadata-only `ALTER TABLE retail_cdc.raw_orders_cdc ADD COLUMN IF NOT EXISTS sales_channel Nullable(String)` (historical parts automatically synthesize `NULL`), followed by recreating `kafka_orders` + `mv_orders_cdc` while preserving consumer group `ch_retail_cdc_orders_v1` (Redpanda retains offsets with zero message loss).
    3. Executes metadata-only `ALTER TABLE public.orders ADD COLUMN IF NOT EXISTS sales_channel VARCHAR(32) DEFAULT 'web'` on live `pg-oltp` and asserts `pg_replication_slots.active_pid` remains unchanged (Debezium `pgoutput` dynamically ingests the updated relation message without restarting).
    4. Verifies live LSN-fenced `INSERT` (`mobile_app`) + `UPDATE` (`partner_api`) propagation, historical `NULL` compatibility, `dbt build` (`42/42 PASS`), and clean test-row removal.

### Pillar 3 — Containerized `dbt-clickhouse` Real-Time Models & Tests
- Packaged cleanly in [`docker/dbt/Dockerfile`](docker/dbt/Dockerfile) (`python:3.11-slim` + `dbt-core==1.8.8` + `dbt-clickhouse==1.8.5`) with read-only project mount and `/tmp` logs/target paths so host repositories remain completely clean.
- **Staging Views** (`stg_customers`, `stg_products`, `stg_orders`, `stg_order_items`): Deterministic deduplication via `row_number() OVER (PARTITION BY <pk> ORDER BY _version DESC, _ingested_at DESC) = 1` + `WHERE _is_deleted = 0` so live `INSERT`, `UPDATE`, and `DELETE` events are immediately accurate without waiting for ClickHouse background merges.
- **Serving Marts** (`MergeTree()` tables):
  - [`mart_realtime_sales_hourly.sql`](dbt_project/models/marts/mart_realtime_sales_hourly.sql): Hourly order volume, active customers, gross revenue, and average order value by status and currency.
  - [`mart_customer_ltv.sql`](dbt_project/models/marts/mart_customer_ltv.sql): Customer lifetime orders, non-cancelled total spend, and dynamic loyalty tier (`BRONZE` / `SILVER` / `GOLD`).
- **36 Data Tests** (`not_null`, `unique`, `accepted_values`, `relationships`) + singular tests ([`assert_no_negative_order_total.sql`](dbt_project/tests/assert_no_negative_order_total.sql), [`assert_mart_revenue_matches_staging.sql`](dbt_project/tests/assert_mart_revenue_matches_staging.sql)) + **4 Source Freshness SLAs** (`dbt source freshness` on `_ingested_at`).

### Pillar 4 — Declarative YAML Data Contracts & Live OLTP↔OLAP Reconciliation
- Contracts: [`contracts/orders_contract.yaml`](contracts/orders_contract.yaml) and [`contracts/customers_contract.yaml`](contracts/customers_contract.yaml).
- Validator CLI ([`src/contracts/validator.py`](src/contracts/validator.py)):
  - `--mode offline`: Validates YAML contract schema and evaluates synthetic row fixtures in unit tests / CI.
  - `--mode live`: Connects to live PostgreSQL (`psycopg2`) and ClickHouse HTTP API (via `X-ClickHouse-User` / `X-ClickHouse-Key` headers) to verify required columns, ClickHouse column types (`schema_column_types`), freshness SLA, null rates, primary-key uniqueness, enum domains, and exact OLTP↔OLAP active row count and GMV parity.

---

## Live Verification Evidence (Measured End-to-End Run)

All metrics below were captured directly from a clean cold-boot run of `docker compose -p dataops_cdc up -d --build`, `python -m src.linter.zero_downtime_linter migrations/changesets/`, and back-to-back runs of `python scripts/verify_e2e_realtime_cdc.py`:

| Verification Gate | Command / Operation | Measured Live Result | Status |
| :--- | :--- | :--- | :---: |
| **Zero-Downtime DDL Linter** | `python -m src.linter.zero_downtime_linter migrations/changesets/` | `4 files \| 30 statements \| 0 findings` | PASS |
| **Liquibase Migrations** | `liquibase/liquibase:4.29` container `update` | `4 changesets applied` (`001`–`004`), `Exited (0)` | PASS |
| **Debezium Snapshot** | `retail-pg-cdc-connector` (`pgoutput`, `debezium_cdc`) | `customers=6`, `products=6`, `orders=8`, `order_items=13` | PASS |
| **Live CDC `INSERT` Latency** | `INSERT order_id=9001 ($199.95 PENDING)` -> ClickHouse | **`443.8 ms`** (LSN-fenced commit-to-ClickHouse visibility) | PASS |
| **Live CDC `UPDATE` Latency** | `UPDATE order_id=9001 -> $249.95 PAID` -> ClickHouse | **`1027.6 ms`** (LSN-fenced commit-to-ClickHouse visibility) | PASS |
| **Same-ms Double `UPDATE`** | Two `UPDATE`s on `order_id=9002` in one PG tx (`$80 -> $85`) | Deterministic LSN tie-break (`$85.00 SHIPPED` wins) | PASS |
| **Live CDC `DELETE` Latency** | `DELETE order_id=9002` (`_op='d'`, `_is_deleted=1`) | **`558.1 ms`** (LSN-fenced commit-to-ClickHouse visibility) | PASS |
| **`dbt-clickhouse` Build** | `docker compose -p dataops_cdc run --rm dbt build` (2x) | **`Done. PASS=42 WARN=0 ERROR=0 SKIP=0 TOTAL=42`** (`1.11s` / `1.18s`) | PASS |
| **`dbt` Source Freshness** | `docker compose -p dataops_cdc run --rm dbt source freshness` | **`4/4 sources PASS`** (`0.27s`) | PASS |
| **Live Data Contracts** | `python -m src.contracts.validator --contract-dir contracts --mode live` | `2/2 contracts PASS` (schema cols + types), `PG orders=9 == CH stg_orders=9`, **GMV `$4100.95 == $4100.95`** (`abs_diff=0.0000`) | PASS |
| **Live Schema Evolution (Bottom-Up)** | `python scripts/drill_schema_evolution.py` (ZERO restarts) | PG `ADD COLUMN` **`14.6 ms`**, CH sink evolve **`3170.3 ms`**, walsender PID **`126 -> 126` UNCHANGED** | PASS |
| **Post-Evolution CDC Latency** | `INSERT order_id=9501 (mobile_app)` -> `UPDATE (partner_api)` | **`892.0 ms`** (`INSERT`) / **`541.2 ms`** (`UPDATE`), historical orders **`8/8 NULL`**, `dbt build` **`42/42 PASS`** (`1.09s`) | PASS |

<details>
<summary>Verified ClickHouse Live Audit & Serving Mart Output</summary>

```text
=== RAW CDC AUDIT (orders 9001 & 9002) ===
   ┌─order_id─┬─status──┬─total_amount─┬─_op─┬─_is_deleted─┬─_source_lsn─┬────────────_version─┐
1. │     9001 │ PAID    │       249.95 │ u   │           0 │    26996880 │ 4611686018454384784 │
2. │     9002 │ PENDING │           75 │ d   │           1 │    26997720 │ 4611686018454385624 │
   └──────────┴─────────┴──────────────┴─────┴─────────────┴─────────────┴─────────────────────┘

=== MART CUSTOMER LTV (retail_mart.mart_customer_ltv) ===
   ┌─customer_id─┬─customer_code─┬─full_name───────┬─lifetime_orders─┬─total_spend─┬─loyalty_tier─┐
1. │           1 │ CUST-1001     │ Elena Vance     │               3 │     1585.45 │ GOLD         │
2. │           3 │ CUST-1003     │ Sofia Lindqvist │               1 │        1108 │ GOLD         │
3. │           2 │ CUST-1002     │ Marcus Chen     │               2 │         499 │ SILVER       │
4. │           5 │ CUST-1005     │ Hana Takahashi  │               1 │         380 │ SILVER       │
5. │           4 │ CUST-1004     │ Liam OConnor    │               1 │       244.5 │ BRONZE       │
6. │           6 │ CUST-1006     │ Noah Patel      │               1 │         189 │ BRONZE       │
   └─────────────┴───────────────┴─────────────────┴─────────────────┴─────────────┴──────────────┘
```

</details>

---

## Quick Start

### Prerequisites
- Docker Engine & Docker Compose v2+
- Python 3.10+ (`pip install -r requirements.txt`)

### 1. Configure Local Environment
```bash
cp .env.example .env
# Edit .env locally if desired (never commit .env)
```

### 2. Boot the Isolated Local Stack
All services bind exclusively to `127.0.0.1` on isolated high ports:

| Service | Container Image | Local Endpoint |
| :--- | :--- | :--- |
| `pg-oltp` | `postgres:16` | `127.0.0.1:25432` |
| `liquibase` | `liquibase/liquibase:4.29` | One-shot init job (`Exited 0`) |
| `redpanda` | `redpandadata/redpanda:v24.2.10` | Kafka `127.0.0.1:29092`, Admin `127.0.0.1:29644` |
| `debezium` | `quay.io/debezium/connect:2.7.3.Final` | REST API `127.0.0.1:28083` |
| `clickhouse` | `clickhouse/clickhouse-server:24.8` | HTTP `127.0.0.1:28123`, Native `127.0.0.1:29000` |
| `dbt` | Custom (`docker/dbt/Dockerfile`) | On-demand via `docker compose -p dataops_cdc run --rm dbt build` |

```bash
docker compose -p dataops_cdc up -d
docker compose -p dataops_cdc --profile tools build dbt
```

### 3. Run Quality Gates & Live E2E CDC Verification
```bash
# 1. Zero-downtime SQL DDL lint
python -m src.linter.zero_downtime_linter migrations/changesets/

# 2. Live INSERT + UPDATE + DELETE CDC drill, dbt build & live Data Contracts parity
python scripts/verify_e2e_realtime_cdc.py

# 3. Live Zero-Downtime ADD COLUMN Schema Evolution drill (zero restarts)
python scripts/drill_schema_evolution.py

# 4. Unit & repository hygiene test suite
python -m pytest -v
```

### 4. Clean Teardown
```bash
docker compose -p dataops_cdc --profile tools down -v --remove-orphans
```

---

## Repository Structure

```text
dataops-cdc-platform-blueprint/
├── .env.example
├── .github/workflows/dataops-ci.yml
├── docker-compose.yml
├── Makefile
├── postgres/init/01_init_cdc_user.sh
├── migrations/
│   ├── changelog-master.xml
│   └── changesets/
│       ├── 001_create_retail_oltp.sql
│       ├── 002_seed_initial_data.sql
│       ├── 003_add_indexes_concurrently.sql
│       └── 004_add_status_check_not_valid.sql
├── debezium/
│   ├── connectors/pg_retail_connector.json
│   └── register_connector.sh
├── clickhouse/init/01_cdc_pipeline.sql
├── docker/dbt/Dockerfile
├── dbt_project/
│   ├── dbt_project.yml
│   ├── profiles.yml
│   ├── models/
│   │   ├── sources.yml
│   │   ├── schema.yml
│   │   ├── staging/{stg_customers,stg_products,stg_orders,stg_order_items}.sql
│   │   └── marts/{mart_realtime_sales_hourly,mart_customer_ltv}.sql
│   └── tests/{assert_no_negative_order_total,assert_mart_revenue_matches_staging}.sql
├── contracts/{orders_contract,customers_contract}.yaml
├── src/
│   ├── linter/zero_downtime_linter.py
│   └── contracts/validator.py
├── scripts/
│   ├── verify_e2e_realtime_cdc.py
│   └── drill_schema_evolution.py
└── tests/{test_zero_downtime_linter,test_data_contracts,test_repo_hygiene}.py
```

---

## License

Licensed under the [MIT License](./LICENSE).

