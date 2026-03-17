from datetime import datetime, timezone

from defi_yield_aggregator.transforms.defillama import build_yield_snapshot_records
from defi_yield_aggregator.models.defillama import DefiLlamaPoolRecord, ExtractBatch
from defi_yield_aggregator.utils.ids import make_canonical_pool_id
from defi_yield_aggregator.utils.strings import slugify


def test_slugify_is_stable_and_ascii() -> None:
    """Проверить, что slugify работает стабильно и возвращает ASCII-значение."""
    assert slugify("Arbitrum One") == "arbitrum-one"
    assert slugify("  USDC.e / Stable ") == "usdc-e-stable"


def test_canonical_pool_id_is_deterministic() -> None:
    """Проверить детерминированность канонического идентификатора пула."""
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


def test_snapshot_builder_prefers_reported_total_apy() -> None:
    """Проверить, что builder использует итоговый APY, пришедший от источника."""
    batch = ExtractBatch(
        run_id="test-run",
        source_name="defillama",
        endpoint_name="pools",
        extracted_at=datetime(2026, 1, 1, tzinfo=timezone.utc),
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
    """Проверить, что builder корректно вычисляет итоговый APY из компонентов."""
    batch = ExtractBatch(
        run_id="test-run",
        source_name="defillama",
        endpoint_name="pools",
        extracted_at=datetime(2026, 1, 1, tzinfo=timezone.utc),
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
