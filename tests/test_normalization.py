from datetime import UTC, datetime

from defi_yield_aggregator.models.defillama import DefiLlamaPoolRecord, ExtractBatch
from defi_yield_aggregator.transforms.defillama import (
    build_pool_records,
    build_yield_snapshot_records,
)
from defi_yield_aggregator.utils.ids import make_canonical_pool_id
from defi_yield_aggregator.utils.strings import slugify


def test_slugify_is_stable_and_ascii() -> None:
    """Проверить slug для строки с разными символами."""
    assert slugify("Arbitrum One") == "arbitrum-one"
    assert slugify("  USDC.e / Stable ") == "usdc-e-stable"


def test_canonical_pool_id_is_deterministic() -> None:
    """Проверить стабильность pool_id."""
    pool_id_1 = make_canonical_pool_id(
        source_name="defillama",
        source_pool_id="pool-123",
        protocol_name="Aave V3",
        chain_name="Arbitrum",
        symbol="USDC",
    )
    pool_id_2 = make_canonical_pool_id(
        source_name="defillama",
        source_pool_id="pool-123",
        protocol_name="Aave V3",
        chain_name="Arbitrum",
        symbol="USDC",
    )
    assert pool_id_1 == pool_id_2


def test_canonical_pool_id_stays_stable_when_metadata_changes() -> None:
    """Один внешний id должен давать один pool_id."""
    original_pool_id = make_canonical_pool_id(
        source_name="defillama",
        source_pool_id="pool-123",
        protocol_name="Aave V3",
        chain_name="Arbitrum",
        symbol="USDC",
    )
    updated_pool_id = make_canonical_pool_id(
        source_name="defillama",
        source_pool_id="pool-123",
        protocol_name="Aave",
        chain_name="Arbitrum One",
        symbol="USDC.e",
    )
    assert original_pool_id == updated_pool_id


def test_canonical_pool_id_keeps_similar_source_ids_separate() -> None:
    """Похожие внешние id не должны склеиваться."""
    pool_id_1 = make_canonical_pool_id(
        source_name="beefy",
        source_pool_id="curve-usdc/usdt",
        protocol_name="Beefy",
        chain_name="Ethereum",
        symbol="USDC/USDT",
    )
    pool_id_2 = make_canonical_pool_id(
        source_name="beefy",
        source_pool_id="curve-usdc usdt",
        protocol_name="Beefy",
        chain_name="Ethereum",
        symbol="USDC USDT",
    )

    assert pool_id_1 != pool_id_2


def test_pool_builder_deduplicates_same_source_pool_within_batch() -> None:
    """Повтор пула не должен создавать дубликаты."""
    batch = ExtractBatch(
        run_id="test-run",
        source_name="defillama",
        endpoint_name="pools",
        extracted_at=datetime(2026, 1, 1, tzinfo=UTC),
        raw_payload={"status": "ok", "data": []},
        records=[
            DefiLlamaPoolRecord.model_validate(
                {
                    "pool": "pool-1",
                    "chain": "Ethereum",
                    "project": "Compound",
                    "symbol": "USDC",
                }
            ),
            DefiLlamaPoolRecord.model_validate(
                {
                    "pool": "pool-1",
                    "chain": "Ethereum",
                    "project": "Compound",
                    "symbol": "USDT",
                }
            ),
        ],
    )

    pools = build_pool_records(batch)

    assert len(pools) == 1
    assert pools[0].source_pool_id == "pool-1"
    assert pools[0].symbol == "USDT"


def test_snapshot_builder_prefers_reported_total_apy() -> None:
    """Проверить, что готовый APY важнее расчетного."""
    batch = ExtractBatch(
        run_id="test-run",
        source_name="defillama",
        endpoint_name="pools",
        extracted_at=datetime(2026, 1, 1, tzinfo=UTC),
        raw_payload={"status": "ok", "data": []},
        records=[
            DefiLlamaPoolRecord.model_validate(
                {
                    "pool": "pool-1",
                    "chain": "Ethereum",
                    "project": "Compound",
                    "symbol": "USDC",
                    "apy": 7.2,
                    "apyBase": 3.1,
                    "apyReward": 2.2,
                }
            )
        ],
    )

    snapshots = build_yield_snapshot_records(batch)
    assert len(snapshots) == 1
    assert snapshots[0].apy_total == 7.2
    assert snapshots[0].quality_status == "ok"


def test_snapshot_builder_derives_total_apy_when_missing() -> None:
    """Проверить расчет APY из частей."""
    batch = ExtractBatch(
        run_id="test-run",
        source_name="defillama",
        endpoint_name="pools",
        extracted_at=datetime(2026, 1, 1, tzinfo=UTC),
        raw_payload={"status": "ok", "data": []},
        records=[
            DefiLlamaPoolRecord.model_validate(
                {
                    "pool": "pool-1",
                    "chain": "Ethereum",
                    "project": "Compound",
                    "symbol": "USDC",
                    "apyBase": 3.1,
                    "apyReward": 2.2,
                }
            )
        ],
    )

    snapshots = build_yield_snapshot_records(batch)
    assert snapshots[0].apy_total == 5.3


def test_snapshot_builder_reuses_existing_pool_id_and_deduplicates() -> None:
    """Повторный прогон должен использовать старый pool_id."""
    batch = ExtractBatch(
        run_id="test-run",
        source_name="defillama",
        endpoint_name="pools",
        extracted_at=datetime(2026, 1, 1, tzinfo=UTC),
        raw_payload={"status": "ok", "data": []},
        records=[
            DefiLlamaPoolRecord.model_validate(
                {
                    "pool": "pool-1",
                    "chain": "Ethereum",
                    "project": "Compound",
                    "symbol": "USDC",
                    "apyBase": 3.0,
                    "apyReward": 2.0,
                }
            ),
            DefiLlamaPoolRecord.model_validate(
                {
                    "pool": "pool-1",
                    "chain": "Ethereum",
                    "project": "Compound V3",
                    "symbol": "USDC.e",
                    "apyBase": 3.1,
                    "apyReward": 2.2,
                }
            ),
        ],
    )

    snapshots = build_yield_snapshot_records(
        batch,
        pool_id_overrides={"pool-1": "pool_existing"},
    )

    assert len(snapshots) == 1
    assert snapshots[0].pool_id == "pool_existing"
    assert snapshots[0].apy_total == 5.3
