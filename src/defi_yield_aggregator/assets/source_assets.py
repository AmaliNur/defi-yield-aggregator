"""Dagster assets для дополнительных источников контекста."""

from dagster import AssetExecutionContext, MaterializeResult, asset

from defi_yield_aggregator.clients.supplementary_sources import (
    EthereumRpcClient,
    TheGraphClient,
)
from defi_yield_aggregator.db import get_engine
from defi_yield_aggregator.models.sources import SourceContextRecord
from defi_yield_aggregator.repository.analytics_repository import AnalyticsRepository
from defi_yield_aggregator.settings import get_settings


def _get_repository() -> AnalyticsRepository:
    return AnalyticsRepository(get_engine())


@asset(group_name="raw", compute_kind="graphql")
def raw_thegraph_subgraph_meta(context: AssetExecutionContext) -> SourceContextRecord:
    """Опросить The Graph subgraph `_meta` как дополнительный источник контекста."""

    record = TheGraphClient(get_settings()).fetch_subgraph_meta()
    context.log.info("The Graph source status: %s", record.status)
    return record


@asset(group_name="raw", compute_kind="rpc")
def raw_ethereum_rpc_head(context: AssetExecutionContext) -> SourceContextRecord:
    """Опросить Ethereum JSON-RPC и получить текущую высоту блока."""

    record = EthereumRpcClient(get_settings()).fetch_chain_head()
    context.log.info("Ethereum RPC source status: %s", record.status)
    return record


@asset(group_name="mart", compute_kind="sql")
def mart_thegraph_data_freshness(
    context: AssetExecutionContext,
    raw_thegraph_subgraph_meta: SourceContextRecord,
) -> MaterializeResult:
    """Записать статус The Graph в общую freshness-витрину."""

    _get_repository().upsert_source_context(raw_thegraph_subgraph_meta)
    context.log.info("Freshness-строка The Graph обновлена")
    return _to_materialize_result(raw_thegraph_subgraph_meta)


@asset(group_name="mart", compute_kind="sql")
def mart_ethereum_rpc_data_freshness(
    context: AssetExecutionContext,
    raw_ethereum_rpc_head: SourceContextRecord,
) -> MaterializeResult:
    """Записать статус RPC endpoint-а в общую freshness-витрину."""

    _get_repository().upsert_source_context(raw_ethereum_rpc_head)
    context.log.info("Freshness-строка Ethereum RPC обновлена")
    return _to_materialize_result(raw_ethereum_rpc_head)


def _to_materialize_result(record: SourceContextRecord) -> MaterializeResult:
    return MaterializeResult(
        metadata={
            "source_name": record.source_name,
            "endpoint_name": record.endpoint_name,
            "record_count": record.record_count,
            "status": record.status,
        }
    )
