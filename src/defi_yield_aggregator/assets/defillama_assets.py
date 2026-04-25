"""Dagster assets для первого сквозного ETL-контура на базе DeFiLlama."""

from dagster import AssetExecutionContext, MaterializeResult, asset

from defi_yield_aggregator.clients.defillama_client import DefiLlamaClient
from defi_yield_aggregator.db import get_engine
from defi_yield_aggregator.models.defillama import ExtractBatch
from defi_yield_aggregator.repository.analytics_repository import AnalyticsRepository
from defi_yield_aggregator.settings import get_settings
from defi_yield_aggregator.transforms.defillama import (
    build_chain_records,
    build_enriched_yield_snapshot_records,
    build_pool_health_signal_records,
    build_pool_opportunity_records,
    build_pool_records,
    build_protocol_records,
    build_yield_snapshot_records,
)


def _get_repository() -> AnalyticsRepository:
    return AnalyticsRepository(get_engine())


@asset(group_name="raw", compute_kind="http")
def raw_defillama_pools(context: AssetExecutionContext) -> ExtractBatch:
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
    context: AssetExecutionContext,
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
    context: AssetExecutionContext,
    raw_defillama_pools: ExtractBatch,
) -> MaterializeResult:
    """Обновить каноническую факт-таблицу снимков доходности."""

    repository = _get_repository()
    pool_id_mapping = repository.get_pool_id_mapping(
        source_name=raw_defillama_pools.source_name,
        source_pool_ids=(record.source_pool_id for record in raw_defillama_pools.records),
    )
    snapshots = build_yield_snapshot_records(
        raw_defillama_pools,
        pool_id_overrides=pool_id_mapping,
    )
    snapshot_count = repository.upsert_yield_snapshots(snapshots)

    context.log.info("Обновлено %s снимков доходности", snapshot_count)
    return MaterializeResult(metadata={"snapshot_count": snapshot_count})


@asset(group_name="int", compute_kind="python", deps=[stg_defillama_yield_snapshots])
def int_defillama_yield_snapshots_enriched(
    context: AssetExecutionContext,
) -> MaterializeResult:
    """Обогатить snapshot'ы rolling-метриками и quality/risk атрибутами."""

    repository = _get_repository()
    inputs = repository.get_yield_snapshot_enrichment_inputs()
    enriched = build_enriched_yield_snapshot_records(inputs)
    row_count = repository.replace_yield_snapshots_enriched(enriched)
    high_risk_count = sum(1 for row in enriched if row.risk_level == "high")

    context.log.info(
        "Enriched-слой int.yield_snapshots_enriched пересобран, строк: %s, high risk: %s",
        row_count,
        high_risk_count,
    )
    return MaterializeResult(
        metadata={
            "row_count": row_count,
            "high_risk_count": high_risk_count,
            "pool_count": len({row.pool_id for row in enriched}),
        }
    )


@asset(group_name="mart", compute_kind="sql", deps=[int_defillama_yield_snapshots_enriched])
def mart_pool_latest(context: AssetExecutionContext) -> MaterializeResult:
    """Пересобрать витрину текущего состояния пулов для обзорных BI-дашбордов."""

    row_count = _get_repository().rebuild_pool_latest()
    context.log.info("Витрина mart.pool_latest пересобрана, строк: %s", row_count)
    return MaterializeResult(metadata={"row_count": row_count})


@asset(group_name="mart", compute_kind="sql", deps=[int_defillama_yield_snapshots_enriched])
def mart_pool_yield_daily(context: AssetExecutionContext) -> MaterializeResult:
    """Пересобрать дневную витрину доходности для стабильной BI-аналитики."""

    row_count = _get_repository().rebuild_pool_yield_daily()
    context.log.info("Витрина mart.pool_yield_daily пересобрана, строк: %s", row_count)
    return MaterializeResult(metadata={"row_count": row_count})


@asset(group_name="mart", compute_kind="python", deps=[int_defillama_yield_snapshots_enriched])
def mart_pool_health_signals(context: AssetExecutionContext) -> MaterializeResult:
    """Построить операционную витрину текущих сигналов качества и риска по пулам."""

    repository = _get_repository()
    latest_rows = repository.get_latest_enriched_snapshots()
    signals = build_pool_health_signal_records(latest_rows)
    row_count = repository.replace_pool_health_signals(signals)

    context.log.info("Витрина mart.pool_health_signals пересобрана, строк: %s", row_count)
    return MaterializeResult(
        metadata={
            "row_count": row_count,
            "needs_review_count": sum(
                1 for signal in signals if signal.health_signal == "needs_review"
            ),
        }
    )


@asset(group_name="mart", compute_kind="python", deps=[int_defillama_yield_snapshots_enriched])
def mart_pool_opportunities_latest(context: AssetExecutionContext) -> MaterializeResult:
    """Построить ranking-витрину пулов для выбора интересных возможностей."""

    repository = _get_repository()
    latest_rows = repository.get_latest_enriched_snapshots()
    opportunities = build_pool_opportunity_records(latest_rows)
    row_count = repository.replace_pool_opportunities_latest(opportunities)

    context.log.info(
        "Витрина mart.pool_opportunities_latest пересобрана, строк: %s",
        row_count,
    )
    return MaterializeResult(
        metadata={
            "row_count": row_count,
            "core_count": sum(
                1 for opportunity in opportunities if opportunity.opportunity_bucket == "core"
            ),
        }
    )


@asset(group_name="mart", compute_kind="sql", deps=[int_defillama_yield_snapshots_enriched])
def mart_protocol_yield_daily(context: AssetExecutionContext) -> MaterializeResult:
    """Пересобрать дневную витрину сравнения по протоколам и сетям."""

    row_count = _get_repository().rebuild_protocol_yield_daily()
    context.log.info("Витрина mart.protocol_yield_daily пересобрана, строк: %s", row_count)
    return MaterializeResult(metadata={"row_count": row_count})


@asset(group_name="mart", compute_kind="sql", deps=[stg_defillama_yield_snapshots])
def mart_data_freshness(
    context: AssetExecutionContext,
    raw_defillama_pools: ExtractBatch,
) -> MaterializeResult:
    """Обновить витрину свежести данных для эксплуатационного мониторинга."""

    status = "ok" if raw_defillama_pools.records else "warning_empty"
    details: dict[str, object] = {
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
