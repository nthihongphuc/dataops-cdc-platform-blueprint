COMPOSE := docker compose -p dataops_cdc

.PHONY: up down ps logs lint dbt-build dbt-freshness verify-e2e drill-schema-evolution validate-contracts test

up:
	$(COMPOSE) up -d --build

down:
	$(COMPOSE) --profile tools down -v --remove-orphans

ps:
	$(COMPOSE) ps -a

logs:
	$(COMPOSE) logs --tail=100

lint:
	python -m src.linter.zero_downtime_linter migrations/changesets/

dbt-build:
	$(COMPOSE) run --rm dbt build

dbt-freshness:
	$(COMPOSE) run --rm dbt source freshness

validate-contracts:
	python -m src.contracts.validator --contract-dir contracts --mode live

verify-e2e:
	python scripts/verify_e2e_realtime_cdc.py

drill-schema-evolution:
	python scripts/drill_schema_evolution.py

test:
	python -m pytest -v
