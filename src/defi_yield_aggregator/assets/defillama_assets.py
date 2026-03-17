"""Dagster assets для первого сквозного ETL-контура на базе DeFiLlama."""

from __future__ import annotations

from dagster import MaterializeResult, asset

from defi_yield_aggregator.clients.defillama_client import DefiLlamaClient
from defi_yield_aggregator.db import get_engine
from defi_yield_aggregator.models.defillama import ExtractBatch
from defi_yield_aggregator.repository.analytics_repository import AnalyticsRepository
from defi_yield_aggregator.settings import get_settings
from defi_yield_aggregator.transforms.defillama import (
    build_chain_records,
    build_pool_records,
    build_protocol_records,
    build_yield_snapshot_records,
)


def _get_repository() -> AnalyticsRepository:
    return AnalyticsRepository(get_engine())


@asset(group_name="raw", compute_kind="http")
def raw_defillama_pools(context) -> ExtractBatch:
    """Получить актуальный список пулов DeFiLlama и сохранить сырой payload."""

    settings = get_settings()
    client = DefiLlamaClient(settings)
    batch = client.fetch_pools()

    repository = _get_repository()
    repository.insert_raw_payload(batch)

    context.log.info("Получено %s записей из DeFiLlama", len(batch.records))
    return batch


@asset(group_name="stg", compute_kind="python")
def stg_defillama_reference_data(
    context,
    raw_defillama_pools: ExtractBatch,
) -> MaterializeResult:
    """Обновить справочные сущности, полученные из последнего extractor-run."""

    repository = _get_repository()
    protocols = build_protocol_records(raw_defillama_pools)
    chains = build_chain_records(raw_defillama_pools)
    pools = build_pool_records(raw_defillama_pools)

    protocol_count = repository.upsert_protocols(protocols)
    chain_count = repository.upsert_chains(chains)
    pool_count = repository.upsert_pools(pools)

    context.log.info(
        "Обновлено %s протоколов, %s сетей и %s пулов",
        protocol_count,
        chain_count,
        pool_count,
    )

    return MaterializeResult(
        metadata={
            "protocol_count": protocol_count,
            "chain_count": chain_count,
            "pool_count": pool_count,
        }
    )


@asset(group_name="stg", compute_kind="python", deps=[stg_defillama_reference_data])
def stg_defillama_yield_snapshots(
    context,
    raw_defillama_pools: ExtractBatch,
) -> MaterializeResult:
    """Обновить каноническую факт-таблицу снимков доходности."""

    repository = _get_repository()
    snapshots = build_yield_snapshot_records(raw_defillama_pools)
    snapshot_count = repository.upsert_yield_snapshots(snapshots)

    context.log.info("Обновлено %s снимков доходности", snapshot_count)
    return MaterializeResult(metadata={"snapshot_count": snapshot_count})


@asset(group_name="mart", compute_kind="sql", deps=[stg_defillama_yield_snapshots])
def mart_pool_latest(context) -> MaterializeResult:
    """Пересобрать витрину текущего состояния пулов для обзорных BI-дашбордов."""

    row_count = _get_repository().rebuild_pool_latest()
    context.log.info("Витрина mart.pool_latest пересобрана, строк: %s", row_count)
    return MaterializeResult(metadata={"row_count": row_count})


@asset(group_name="mart", compute_kind="sql", deps=[stg_defillama_yield_snapshots])
def mart_pool_yield_daily(context) -> MaterializeResult:
    """Пересобрать дневную витрину доходности для стабильной BI-аналитики."""

    row_count = _get_repository().rebuild_pool_yield_daily()
    context.log.info("Витрина mart.pool_yield_daily пересобрана, строк: %s", row_count)
    return MaterializeResult(metadata={"row_count": row_count})


@asset(group_name="mart", compute_kind="sql", deps=[stg_defillama_yield_snapshots])
def mart_data_freshness(
    context,
    raw_defillama_pools: ExtractBatch,
) -> MaterializeResult:
    """Обновить витрину свежести данных для эксплуатационного мониторинга."""

    status = "ok" if raw_defillama_pools.records else "warning_empty"
    details = {
        "run_id": raw_defillama_pools.run_id,
        "endpoint_name": raw_defillama_pools.endpoint_name,
    }
    _get_repository().upsert_data_freshness(
        source_name=raw_defillama_pools.source_name,
        extracted_at=raw_defillama_pools.extracted_at,
        record_count=len(raw_defillama_pools.records),
        status=status,
        details=details,
    )

    context.log.info(
        "Витрина mart.data_freshness обновлена для источника %s",
        raw_defillama_pools.source_name,
    )
    return MaterializeResult(
        metadata={
            "source_name": raw_defillama_pools.source_name,
            "record_count": len(raw_defillama_pools.records),
            "status": status,
        }
    )
