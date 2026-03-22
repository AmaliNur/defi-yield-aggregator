from datetime import datetime, timedelta, timezone

from defi_yield_aggregator.models.defillama import (
    EnrichedYieldSnapshotRecord,
    YieldSnapshotEnrichmentInput,
)
from defi_yield_aggregator.transforms.defillama import (
    build_enriched_yield_snapshot_records,
    build_pool_health_signal_records,
    build_pool_opportunity_records,
    calculate_opportunity_score,
)


def test_enriched_snapshot_marks_extreme_apy_as_high_risk() -> None:
    base_time = datetime(2026, 1, 1, tzinfo=timezone.utc)
    rows = [
        YieldSnapshotEnrichmentInput(
            snapshot_ts=base_time,
            pool_id="pool-1",
            protocol_slug="aave",
            chain_slug="ethereum",
            symbol="USDC",
            pool_type="lending",
            stablecoin=True,
            exposure="single",
            tvl_usd=150_000,
            apy_base=4.0,
            apy_reward=1.0,
            apy_total=5.0,
            source_name="defillama",
            extracted_at=base_time,
            quality_status="ok",
        ),
        YieldSnapshotEnrichmentInput(
            snapshot_ts=base_time + timedelta(hours=1),
            pool_id="pool-1",
            protocol_slug="aave",
            chain_slug="ethereum",
            symbol="USDC",
            pool_type="lending",
            stablecoin=True,
            exposure="single",
            tvl_usd=160_000,
            apy_base=119.0,
            apy_reward=1.0,
            apy_total=120.0,
            source_name="defillama",
            extracted_at=base_time + timedelta(hours=1),
            quality_status="ok",
        ),
    ]

    enriched = build_enriched_yield_snapshot_records(rows)

    assert len(enriched) == 2
    latest = enriched[-1]
    assert latest.quality_status == "warning_extreme_apy"
    assert latest.risk_level == "high"
    assert latest.apy_delta_prev == 115.0
    assert latest.observations_7d == 2


def test_enriched_snapshot_captures_low_liquidity_and_volatility() -> None:
    base_time = datetime(2026, 1, 1, tzinfo=timezone.utc)
    rows = [
        YieldSnapshotEnrichmentInput(
            snapshot_ts=base_time,
            pool_id="pool-2",
            protocol_slug="curve",
            chain_slug="arbitrum",
            symbol="USDT",
            pool_type="stable",
            stablecoin=True,
            exposure="single",
            tvl_usd=5_000,
            apy_base=2.0,
            apy_reward=0.0,
            apy_total=2.0,
            source_name="defillama",
            extracted_at=base_time,
            quality_status="ok",
        ),
        YieldSnapshotEnrichmentInput(
            snapshot_ts=base_time + timedelta(hours=1),
            pool_id="pool-2",
            protocol_slug="curve",
            chain_slug="arbitrum",
            symbol="USDT",
            pool_type="stable",
            stablecoin=True,
            exposure="single",
            tvl_usd=4_800,
            apy_base=25.0,
            apy_reward=0.0,
            apy_total=25.0,
            source_name="defillama",
            extracted_at=base_time + timedelta(hours=1),
            quality_status="ok",
        ),
        YieldSnapshotEnrichmentInput(
            snapshot_ts=base_time + timedelta(hours=2),
            pool_id="pool-2",
            protocol_slug="curve",
            chain_slug="arbitrum",
            symbol="USDT",
            pool_type="stable",
            stablecoin=True,
            exposure="single",
            tvl_usd=4_700,
            apy_base=4.0,
            apy_reward=0.0,
            apy_total=4.0,
            source_name="defillama",
            extracted_at=base_time + timedelta(hours=2),
            quality_status="ok",
        ),
    ]

    enriched = build_enriched_yield_snapshot_records(rows)

    latest = enriched[-1]
    assert latest.quality_score < 100
    assert latest.risk_level == "medium"
    assert latest.apy_volatility_7d is not None
    assert latest.tvl_avg_7d == 4833.3333


def test_pool_health_signal_classifies_latest_pool_state() -> None:
    rows = [
        EnrichedYieldSnapshotRecord(
            snapshot_ts=datetime(2026, 1, 1, tzinfo=timezone.utc),
            pool_id="pool-stable",
            protocol_slug="aave",
            chain_slug="ethereum",
            symbol="USDC",
            pool_type="lending",
            stablecoin=True,
            exposure="single",
            tvl_usd=250_000,
            apy_base=7.0,
            apy_reward=1.0,
            apy_total=8.0,
            source_name="defillama",
            extracted_at=datetime(2026, 1, 1, tzinfo=timezone.utc),
            source_quality_status="ok",
            quality_status="ok",
            quality_score=96,
            apy_delta_prev=0.5,
            tvl_delta_prev=10_000,
            apy_avg_24h=8.1,
            apy_avg_7d=8.0,
            tvl_avg_7d=245_000,
            apy_volatility_7d=1.2,
            observations_7d=24,
            risk_level="low",
        ),
        EnrichedYieldSnapshotRecord(
            snapshot_ts=datetime(2026, 1, 1, tzinfo=timezone.utc),
            pool_id="pool-review",
            protocol_slug="new-protocol",
            chain_slug="base",
            symbol="XYZ",
            pool_type="farm",
            stablecoin=False,
            exposure="multi",
            tvl_usd=2_000,
            apy_base=180.0,
            apy_reward=15.0,
            apy_total=195.0,
            source_name="defillama",
            extracted_at=datetime(2026, 1, 1, tzinfo=timezone.utc),
            source_quality_status="ok",
            quality_status="warning_extreme_apy",
            quality_score=45,
            apy_delta_prev=90.0,
            tvl_delta_prev=-500.0,
            apy_avg_24h=140.0,
            apy_avg_7d=110.0,
            tvl_avg_7d=3_500,
            apy_volatility_7d=25.0,
            observations_7d=10,
            risk_level="high",
        ),
    ]

    signals = build_pool_health_signal_records(rows)
    by_pool = {signal.pool_id: signal for signal in signals}

    assert by_pool["pool-stable"].health_signal == "stable"
    assert by_pool["pool-review"].health_signal == "needs_review"


def test_opportunity_score_rewards_quality_liquidity_and_stability() -> None:
    row = EnrichedYieldSnapshotRecord(
        snapshot_ts=datetime(2026, 1, 1, tzinfo=timezone.utc),
        pool_id="pool-core",
        protocol_slug="aave",
        chain_slug="ethereum",
        symbol="USDC",
        pool_type="lending",
        stablecoin=True,
        exposure="single",
        tvl_usd=2_500_000,
        apy_base=9.0,
        apy_reward=1.0,
        apy_total=10.0,
        source_name="defillama",
        extracted_at=datetime(2026, 1, 1, tzinfo=timezone.utc),
        source_quality_status="ok",
        quality_status="ok",
        quality_score=97,
        apy_delta_prev=1.0,
        tvl_delta_prev=50_000.0,
        apy_avg_24h=9.8,
        apy_avg_7d=9.7,
        tvl_avg_7d=2_400_000.0,
        apy_volatility_7d=1.5,
        observations_7d=48,
        risk_level="low",
    )

    score = calculate_opportunity_score(row)
    opportunities = build_pool_opportunity_records([row])

    assert score >= 75.0
    assert opportunities[0].opportunity_bucket == "core"


def test_opportunity_score_penalizes_risky_and_unstable_pool() -> None:
    row = EnrichedYieldSnapshotRecord(
        snapshot_ts=datetime(2026, 1, 1, tzinfo=timezone.utc),
        pool_id="pool-watch",
        protocol_slug="farm-x",
        chain_slug="base",
        symbol="XYZ",
        pool_type="farm",
        stablecoin=False,
        exposure="multi",
        tvl_usd=3_000.0,
        apy_base=95.0,
        apy_reward=20.0,
        apy_total=115.0,
        source_name="defillama",
        extracted_at=datetime(2026, 1, 1, tzinfo=timezone.utc),
        source_quality_status="ok",
        quality_status="warning_extreme_apy",
        quality_score=42,
        apy_delta_prev=50.0,
        tvl_delta_prev=-1_500.0,
        apy_avg_24h=80.0,
        apy_avg_7d=70.0,
        tvl_avg_7d=5_000.0,
        apy_volatility_7d=18.0,
        observations_7d=12,
        risk_level="high",
    )

    score = calculate_opportunity_score(row)
    opportunities = build_pool_opportunity_records([row])

    assert score < 55.0
    assert opportunities[0].opportunity_bucket in {"speculative", "watchlist"}
