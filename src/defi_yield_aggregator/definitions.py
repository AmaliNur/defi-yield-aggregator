"""Точка входа Dagster Definitions."""

from __future__ import annotations

from dagster import AssetSelection, Definitions, ScheduleDefinition, define_asset_job

from defi_yield_aggregator.assets.defillama_assets import (
    int_defillama_yield_snapshots_enriched,
    mart_data_freshness,
    mart_pool_health_signals,
    mart_pool_latest,
    mart_pool_opportunities_latest,
    mart_pool_yield_daily,
    mart_protocol_yield_daily,
    raw_defillama_pools,
    stg_defillama_reference_data,
    stg_defillama_yield_snapshots,
)
from defi_yield_aggregator.assets.source_assets import (
    mart_ethereum_rpc_data_freshness,
    mart_thegraph_data_freshness,
    raw_ethereum_rpc_head,
    raw_thegraph_subgraph_meta,
)

all_assets = [
    raw_defillama_pools,
    stg_defillama_reference_data,
    stg_defillama_yield_snapshots,
    int_defillama_yield_snapshots_enriched,
    mart_pool_latest,
    mart_pool_yield_daily,
    mart_protocol_yield_daily,
    mart_pool_health_signals,
    mart_pool_opportunities_latest,
    mart_data_freshness,
    raw_thegraph_subgraph_meta,
    raw_ethereum_rpc_head,
    mart_thegraph_data_freshness,
    mart_ethereum_rpc_data_freshness,
]

hourly_sync_job = define_asset_job(
    name="hourly_defillama_sync",
    selection=AssetSelection.assets(*all_assets),
)

hourly_sync_schedule = ScheduleDefinition(
    job=hourly_sync_job,
    cron_schedule="0 * * * *",
    execution_timezone="UTC",
)


defs = Definitions(
    assets=all_assets,
    jobs=[hourly_sync_job],
    schedules=[hourly_sync_schedule],
)
