"""Ресурсы Dagster для дополнительных источников доходности."""

from dagster import AssetExecutionContext, MaterializeResult, asset

from defi_yield_aggregator.clients.yield_sources import BeefyClient, LidoClient, MorphoClient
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
def raw_beefy_vaults(context: AssetExecutionContext) -> ExtractBatch:
    """Загрузить пулы Beefy и сохранить сырой ответ."""

    batch = BeefyClient(get_settings()).fetch_vaults()
    _get_repository().insert_raw_payload(batch)
    context.log.info("Получено %s записей Beefy", len(batch.records))
    return batch


@asset(group_name="stg", compute_kind="python")
def stg_beefy_reference_data(
    context: AssetExecutionContext,
    raw_beefy_vaults: ExtractBatch,
) -> MaterializeResult:
    """Обновить справочники Beefy."""

    result = _upsert_reference_data(raw_beefy_vaults)
    context.log.info(
        "Обновлены справочники Beefy: протоколов %s, сетей %s, пулов %s",
        result["protocol_count"],
        result["chain_count"],
        result["pool_count"],
    )
    return MaterializeResult(metadata=result)


@asset(group_name="stg", compute_kind="python", deps=[stg_beefy_reference_data])
def stg_beefy_yield_snapshots(
    context: AssetExecutionContext,
    raw_beefy_vaults: ExtractBatch,
) -> MaterializeResult:
    """Записать снимки Beefy в промежуточный слой."""

    snapshot_count = _upsert_yield_snapshots(raw_beefy_vaults)
    context.log.info("Обновлено %s снимков Beefy", snapshot_count)
    return MaterializeResult(metadata={"snapshot_count": snapshot_count})


@asset(group_name="mart", compute_kind="sql", deps=[stg_beefy_yield_snapshots])
def mart_beefy_data_freshness(
    context: AssetExecutionContext,
    raw_beefy_vaults: ExtractBatch,
) -> MaterializeResult:
    """Записать статус свежести Beefy."""

    result = _upsert_data_freshness(raw_beefy_vaults)
    context.log.info("Статус свежести Beefy: %s", result["status"])
    return MaterializeResult(metadata=result)


@asset(group_name="raw", compute_kind="http")
def raw_lido_steth_apr(context: AssetExecutionContext) -> ExtractBatch:
    """Загрузить APR stETH из Lido и сохранить сырой ответ."""

    batch = LidoClient(get_settings()).fetch_steth_apr()
    _get_repository().insert_raw_payload(batch)
    context.log.info("Получено %s записей Lido stETH", len(batch.records))
    return batch


@asset(group_name="stg", compute_kind="python")
def stg_lido_reference_data(
    context: AssetExecutionContext,
    raw_lido_steth_apr: ExtractBatch,
) -> MaterializeResult:
    """Обновить справочники Lido."""

    result = _upsert_reference_data(raw_lido_steth_apr)
    context.log.info(
        "Обновлены справочники Lido: протоколов %s, сетей %s, пулов %s",
        result["protocol_count"],
        result["chain_count"],
        result["pool_count"],
    )
    return MaterializeResult(metadata=result)


@asset(group_name="stg", compute_kind="python", deps=[stg_lido_reference_data])
def stg_lido_yield_snapshots(
    context: AssetExecutionContext,
    raw_lido_steth_apr: ExtractBatch,
) -> MaterializeResult:
    """Записать снимки Lido в промежуточный слой."""

    snapshot_count = _upsert_yield_snapshots(raw_lido_steth_apr)
    context.log.info("Обновлено %s снимков Lido", snapshot_count)
    return MaterializeResult(metadata={"snapshot_count": snapshot_count})


@asset(group_name="mart", compute_kind="sql", deps=[stg_lido_yield_snapshots])
def mart_lido_data_freshness(
    context: AssetExecutionContext,
    raw_lido_steth_apr: ExtractBatch,
) -> MaterializeResult:
    """Записать статус свежести Lido."""

    result = _upsert_data_freshness(raw_lido_steth_apr)
    context.log.info("Статус свежести Lido: %s", result["status"])
    return MaterializeResult(metadata=result)


@asset(group_name="raw", compute_kind="graphql")
def raw_morpho_vaults(context: AssetExecutionContext) -> ExtractBatch:
    """Загрузить пулы Morpho и сохранить сырой ответ."""

    batch = MorphoClient(get_settings()).fetch_vaults()
    _get_repository().insert_raw_payload(batch)
    context.log.info("Получено %s записей Morpho", len(batch.records))
    return batch


@asset(group_name="stg", compute_kind="python")
def stg_morpho_reference_data(
    context: AssetExecutionContext,
    raw_morpho_vaults: ExtractBatch,
) -> MaterializeResult:
    """Обновить справочники Morpho."""

    result = _upsert_reference_data(raw_morpho_vaults)
    context.log.info(
        "Обновлены справочники Morpho: протоколов %s, сетей %s, пулов %s",
        result["protocol_count"],
        result["chain_count"],
        result["pool_count"],
    )
    return MaterializeResult(metadata=result)


@asset(group_name="stg", compute_kind="python", deps=[stg_morpho_reference_data])
def stg_morpho_yield_snapshots(
    context: AssetExecutionContext,
    raw_morpho_vaults: ExtractBatch,
) -> MaterializeResult:
    """Записать снимки Morpho в промежуточный слой."""

    snapshot_count = _upsert_yield_snapshots(raw_morpho_vaults)
    context.log.info("Обновлено %s снимков Morpho", snapshot_count)
    return MaterializeResult(metadata={"snapshot_count": snapshot_count})


@asset(group_name="mart", compute_kind="sql", deps=[stg_morpho_yield_snapshots])
def mart_morpho_data_freshness(
    context: AssetExecutionContext,
    raw_morpho_vaults: ExtractBatch,
) -> MaterializeResult:
    """Записать статус свежести Morpho."""

    result = _upsert_data_freshness(raw_morpho_vaults)
    context.log.info("Статус свежести Morpho: %s", result["status"])
    return MaterializeResult(metadata=result)


def _upsert_reference_data(batch: ExtractBatch) -> dict[str, int]:
    repository = _get_repository()
    protocol_count = repository.upsert_protocols(build_protocol_records(batch))
    chain_count = repository.upsert_chains(build_chain_records(batch))
    pool_count = repository.upsert_pools(build_pool_records(batch))
    return {
        "protocol_count": protocol_count,
        "chain_count": chain_count,
        "pool_count": pool_count,
    }


def _upsert_yield_snapshots(batch: ExtractBatch) -> int:
    repository = _get_repository()
    pool_id_mapping = repository.get_pool_id_mapping(
        source_name=batch.source_name,
        source_pool_ids=(record.source_pool_id for record in batch.records),
    )
    snapshots = build_yield_snapshot_records(batch, pool_id_overrides=pool_id_mapping)
    return repository.upsert_yield_snapshots(snapshots)


def _upsert_data_freshness(batch: ExtractBatch) -> dict[str, str | int]:
    status = str(batch.raw_payload.get("status") or ("ok" if batch.records else "warning_empty"))
    details = {
        "run_id": batch.run_id,
        "endpoint_name": batch.endpoint_name,
        **_details(batch),
    }
    _get_repository().upsert_data_freshness(
        source_name=batch.source_name,
        extracted_at=batch.extracted_at,
        record_count=len(batch.records),
        status=status,
        details=details,
    )
    return {
        "source_name": batch.source_name,
        "record_count": len(batch.records),
        "status": status,
    }


def _details(batch: ExtractBatch) -> dict[str, object]:
    details = batch.raw_payload.get("details")
    return details if isinstance(details, dict) else {}
