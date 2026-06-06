.PHONY: up down logs lint typecheck test test-container apply-schema run-etl start-schedule bootstrap-superset verify-demo

up:
	docker compose up --build -d

down:
	docker compose down

logs:
	docker compose logs -f --tail=200

lint:
	ruff check src tests

typecheck:
	mypy src

test:
	pytest

test-container:
	docker compose exec -T dagster-code python -m pytest

apply-schema:
	docker compose exec -T postgres psql -U postgres -d postgres -f /docker-entrypoint-initdb.d/00-bootstrap-roles.sql
	docker compose exec -T postgres psql -U postgres -d postgres -f /docker-entrypoint-initdb.d/02-analytics-schema.sql
	docker compose exec -T postgres psql -U postgres -d postgres -f /docker-entrypoint-initdb.d/03-analytics-int-layer.sql
	docker compose exec -T postgres psql -U postgres -d postgres -f /docker-entrypoint-initdb.d/04-analytics-comparison-layer.sql
	docker compose exec -T postgres psql -U postgres -d postgres -f /docker-entrypoint-initdb.d/05-superset-read-access.sql

run-etl:
	docker compose exec -T dagster-code dagster job execute -m defi_yield_aggregator.definitions -j hourly_defillama_sync

start-schedule:
	docker compose exec -T dagster-code dagster schedule start -m defi_yield_aggregator.definitions hourly_defillama_sync

bootstrap-superset:
	docker compose --profile bootstrap run --rm superset-bootstrap

verify-demo:
	docker compose ps
	docker compose exec -T dagster-code python -m pytest
	docker compose exec -T postgres psql -U postgres -d analytics -c "select table_name, row_count from (values ('stg.pools', (select count(*) from stg.pools)), ('stg.yield_snapshots', (select count(*) from stg.yield_snapshots)), ('int.yield_snapshots_enriched', (select count(*) from int.yield_snapshots_enriched)), ('mart.pool_latest', (select count(*) from mart.pool_latest)), ('mart.data_freshness', (select count(*) from mart.data_freshness))) as t(table_name, row_count);"
	docker compose exec -T postgres psql -U postgres -d analytics -c "select source_name, status, record_count, details from mart.data_freshness where source_name in ('defillama','beefy','lido','morpho','ethereum_rpc','thegraph') order by source_name;"
	docker compose exec -T postgres psql -U postgres -d superset -c "select 'dashboards' as object_type, count(*) from dashboards where dashboard_title = 'DeFi Yield Aggregator' union all select 'charts', count(*) from slices where slice_name in ('Total Pools Monitored','Total TVL (USD)','Average APY by Chain','Daily Average APY Trend','Protocol Comparison','Protocol APY Over Time','Pool Count by Protocol','Health Signal Distribution','Risk Level by Protocol','Quality Score Distribution','Top Opportunities','Opportunity Buckets') union all select 'dashboard_slices', count(*) from dashboard_slices ds join dashboards d on d.id = ds.dashboard_id where d.dashboard_title = 'DeFi Yield Aggregator';"
