"""Чистые функции преобразования payload'ов DeFiLlama."""

from __future__ import annotations

from defi_yield_aggregator.models.defillama import (
    ChainRecord,
    ExtractBatch,
    PoolRecord,
    ProtocolRecord,
    YieldSnapshotRecord,
)


def build_protocol_records(batch: ExtractBatch) -> list[ProtocolRecord]:
    """Построить набор уникальных записей по протоколам из сырого пакета."""

    seen: dict[str, ProtocolRecord] = {}
    for record in batch.records:
        seen[record.protocol_slug] = ProtocolRecord(
            protocol_slug=record.protocol_slug,
            protocol_name=record.protocol_name,
            category=record.category,
            updated_at=batch.extracted_at,
        )
    return list(seen.values())



def build_chain_records(batch: ExtractBatch) -> list[ChainRecord]:
    """Построить набор уникальных записей по сетям из сырого пакета."""

    seen: dict[str, ChainRecord] = {}
    for record in batch.records:
        seen[record.chain_slug] = ChainRecord(
            chain_slug=record.chain_slug,
            chain_name=record.chain_name,
            updated_at=batch.extracted_at,
        )
    return list(seen.values())



def build_pool_records(batch: ExtractBatch) -> list[PoolRecord]:
    """Построить канонические записи пулов для справочного слоя stg."""

    pools: list[PoolRecord] = []
    for record in batch.records:
        pools.append(
            PoolRecord(
                pool_id=record.canonical_pool_id,
                source_name=batch.source_name,
                source_pool_id=record.source_pool_id,
                protocol_slug=record.protocol_slug,
                chain_slug=record.chain_slug,
                symbol=record.symbol,
                pool_type=record.pool_type,
                underlying_tokens=record.underlying_tokens,
                reward_tokens=record.reward_tokens,
                stablecoin=record.stablecoin,
                exposure=record.exposure,
                updated_at=batch.extracted_at,
            )
        )
    return pools



def build_yield_snapshot_records(batch: ExtractBatch) -> list[YieldSnapshotRecord]:
    """Построить канонические снимки доходности для факт-таблицы."""

    snapshots: list[YieldSnapshotRecord] = []
    for record in batch.records:
        effective_apy = record.effective_apy_total()
        quality_status = "ok" if effective_apy is not None else "warning_missing_apy"
        snapshots.append(
            YieldSnapshotRecord(
                snapshot_ts=batch.extracted_at,
                pool_id=record.canonical_pool_id,
                tvl_usd=record.tvl_usd,
                apy_base=record.apy_base,
                apy_reward=record.apy_reward,
                apy_total=effective_apy,
                source_name=batch.source_name,
                extracted_at=batch.extracted_at,
                quality_status=quality_status,
            )
        )
    return snapshots
