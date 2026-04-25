"""Чистые функции преобразования payload'ов DeFiLlama."""

from __future__ import annotations

from collections import defaultdict, deque
from collections.abc import Iterable, Mapping
from datetime import timedelta
from math import log10
from statistics import fmean, pstdev

from defi_yield_aggregator.models.defillama import (
    ChainRecord,
    EnrichedYieldSnapshotRecord,
    ExtractBatch,
    PoolHealthSignalRecord,
    PoolOpportunityRecord,
    PoolRecord,
    ProtocolRecord,
    YieldSnapshotEnrichmentInput,
    YieldSnapshotRecord,
)

LOW_LIQUIDITY_TVL_USD = 10_000.0
HIGH_YIELD_APY_THRESHOLD = 20.0
EXTREME_APY_THRESHOLD = 100.0
APY_JUMP_THRESHOLD = 15.0
HIGH_VOLATILITY_THRESHOLD = 10.0
ROLLING_WINDOW_DAYS = 7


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

    seen: dict[tuple[str, str], PoolRecord] = {}
    for record in batch.records:
        source_key = (batch.source_name, record.source_pool_id)
        seen[source_key] = PoolRecord(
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
    return list(seen.values())



def build_yield_snapshot_records(
    batch: ExtractBatch,
    *,
    pool_id_overrides: Mapping[str, str] | None = None,
) -> list[YieldSnapshotRecord]:
    """Построить канонические снимки доходности для факт-таблицы.

    Если для части пулов в хранилище уже закреплён pool_id, он должен
    переиспользоваться и в следующих snapshot'ах, даже если внешний источник
    слегка изменил описательные поля этого пула между прогонами.
    """

    resolved_pool_ids = pool_id_overrides or {}
    snapshots_by_key: dict[tuple[object, str], YieldSnapshotRecord] = {}
    for record in batch.records:
        pool_id = resolved_pool_ids.get(record.source_pool_id, record.canonical_pool_id)
        effective_apy = record.effective_apy_total()
        quality_status = "ok" if effective_apy is not None else "warning_missing_apy"
        snapshots_by_key[(batch.extracted_at, pool_id)] = YieldSnapshotRecord(
            snapshot_ts=batch.extracted_at,
            pool_id=pool_id,
            tvl_usd=record.tvl_usd,
            apy_base=record.apy_base,
            apy_reward=record.apy_reward,
            apy_total=effective_apy,
            source_name=batch.source_name,
            extracted_at=batch.extracted_at,
            quality_status=quality_status,
        )
    return list(snapshots_by_key.values())


def build_enriched_yield_snapshot_records(
    rows: list[YieldSnapshotEnrichmentInput],
) -> list[EnrichedYieldSnapshotRecord]:
    """Построить enriched-слой с rolling-метриками и quality/risk сигналами."""

    grouped_rows: dict[str, list[YieldSnapshotEnrichmentInput]] = defaultdict(list)
    for row in sorted(rows, key=lambda item: (item.pool_id, item.snapshot_ts)):
        grouped_rows[row.pool_id].append(row)

    enriched_rows: list[EnrichedYieldSnapshotRecord] = []
    for pool_rows in grouped_rows.values():
        rolling_window: deque[YieldSnapshotEnrichmentInput] = deque()
        previous_row: YieldSnapshotEnrichmentInput | None = None

        for row in pool_rows:
            cutoff = row.snapshot_ts - timedelta(days=ROLLING_WINDOW_DAYS)
            while rolling_window and rolling_window[0].snapshot_ts < cutoff:
                rolling_window.popleft()

            window_with_current = list(rolling_window) + [row]
            last_24h_rows = [
                item
                for item in window_with_current
                if item.snapshot_ts >= row.snapshot_ts - timedelta(days=1)
            ]

            apy_avg_24h = _rounded_mean(item.apy_total for item in last_24h_rows)
            apy_avg_7d = _rounded_mean(item.apy_total for item in window_with_current)
            tvl_avg_7d = _rounded_mean(
                (item.tvl_usd for item in window_with_current),
                digits=4,
            )
            apy_volatility_7d = _rounded_volatility(
                item.apy_total for item in window_with_current
            )
            apy_delta_prev = _rounded_delta(
                current=row.apy_total,
                previous=None if previous_row is None else previous_row.apy_total,
            )
            tvl_delta_prev = _rounded_delta(
                current=row.tvl_usd,
                previous=None if previous_row is None else previous_row.tvl_usd,
                digits=4,
            )
            quality_status, quality_score, risk_level = evaluate_snapshot_quality(
                source_quality_status=row.quality_status,
                tvl_usd=row.tvl_usd,
                apy_total=row.apy_total,
                apy_delta_prev=apy_delta_prev,
                apy_volatility_7d=apy_volatility_7d,
            )

            enriched_rows.append(
                EnrichedYieldSnapshotRecord(
                    snapshot_ts=row.snapshot_ts,
                    pool_id=row.pool_id,
                    protocol_slug=row.protocol_slug,
                    chain_slug=row.chain_slug,
                    symbol=row.symbol,
                    pool_type=row.pool_type,
                    stablecoin=row.stablecoin,
                    exposure=row.exposure,
                    tvl_usd=row.tvl_usd,
                    apy_base=row.apy_base,
                    apy_reward=row.apy_reward,
                    apy_total=row.apy_total,
                    source_name=row.source_name,
                    extracted_at=row.extracted_at,
                    source_quality_status=row.quality_status,
                    quality_status=quality_status,
                    quality_score=quality_score,
                    apy_delta_prev=apy_delta_prev,
                    tvl_delta_prev=tvl_delta_prev,
                    apy_avg_24h=apy_avg_24h,
                    apy_avg_7d=apy_avg_7d,
                    tvl_avg_7d=tvl_avg_7d,
                    apy_volatility_7d=apy_volatility_7d,
                    observations_7d=len(window_with_current),
                    risk_level=risk_level,
                )
            )
            rolling_window.append(row)
            previous_row = row

    return enriched_rows


def build_pool_health_signal_records(
    rows: list[EnrichedYieldSnapshotRecord],
) -> list[PoolHealthSignalRecord]:
    """Собрать текущие health-сигналы по последнему состоянию каждого пула."""

    latest_by_pool: dict[str, EnrichedYieldSnapshotRecord] = {}
    for row in sorted(rows, key=lambda item: (item.pool_id, item.snapshot_ts)):
        latest_by_pool[row.pool_id] = row

    signals: list[PoolHealthSignalRecord] = []
    for row in latest_by_pool.values():
        signals.append(
            PoolHealthSignalRecord(
                pool_id=row.pool_id,
                snapshot_ts=row.snapshot_ts,
                protocol_slug=row.protocol_slug,
                chain_slug=row.chain_slug,
                symbol=row.symbol,
                pool_type=row.pool_type,
                stablecoin=row.stablecoin,
                tvl_usd=row.tvl_usd,
                apy_total=row.apy_total,
                quality_status=row.quality_status,
                quality_score=row.quality_score,
                risk_level=row.risk_level,
                health_signal=classify_pool_health_signal(row),
            )
        )
    return signals


def build_pool_opportunity_records(
    rows: list[EnrichedYieldSnapshotRecord],
) -> list[PoolOpportunityRecord]:
    """Собрать витрину актуальных пулов с risk-adjusted opportunity score."""

    latest_by_pool: dict[str, EnrichedYieldSnapshotRecord] = {}
    for row in sorted(rows, key=lambda item: (item.pool_id, item.snapshot_ts)):
        latest_by_pool[row.pool_id] = row

    opportunities: list[PoolOpportunityRecord] = []
    for row in latest_by_pool.values():
        score = calculate_opportunity_score(row)
        opportunities.append(
            PoolOpportunityRecord(
                pool_id=row.pool_id,
                snapshot_ts=row.snapshot_ts,
                protocol_slug=row.protocol_slug,
                chain_slug=row.chain_slug,
                symbol=row.symbol,
                pool_type=row.pool_type,
                stablecoin=row.stablecoin,
                tvl_usd=row.tvl_usd,
                apy_total=row.apy_total,
                apy_base=row.apy_base,
                apy_reward=row.apy_reward,
                apy_avg_7d=row.apy_avg_7d,
                apy_delta_prev=row.apy_delta_prev,
                apy_volatility_7d=row.apy_volatility_7d,
                quality_status=row.quality_status,
                quality_score=row.quality_score,
                risk_level=row.risk_level,
                opportunity_score=score,
                opportunity_bucket=classify_opportunity_bucket(score),
            )
        )

    return sorted(
        opportunities,
        key=lambda item: (-item.opportunity_score, item.protocol_slug, item.pool_id),
    )


def evaluate_snapshot_quality(
    *,
    source_quality_status: str,
    tvl_usd: float | None,
    apy_total: float | None,
    apy_delta_prev: float | None,
    apy_volatility_7d: float | None,
) -> tuple[str, int, str]:
    """Оценить качество и риск snapshot'а по простому rule-based профилю."""

    score = 100
    flags: set[str] = set()

    if tvl_usd is None or tvl_usd <= 0:
        score -= 45
        flags.add("invalid_tvl")
    elif tvl_usd < LOW_LIQUIDITY_TVL_USD:
        score -= 10
        flags.add("low_liquidity")

    if apy_total is None:
        score -= 30
        flags.add("missing_apy")
    else:
        if abs(apy_total) > EXTREME_APY_THRESHOLD:
            score -= 25
            flags.add("extreme_apy")
        if apy_delta_prev is not None and abs(apy_delta_prev) > APY_JUMP_THRESHOLD:
            score -= 15
            flags.add("apy_jump")
        if apy_volatility_7d is not None and apy_volatility_7d > HIGH_VOLATILITY_THRESHOLD:
            score -= 10
            flags.add("high_volatility")

    score = max(0, score)

    if "invalid_tvl" in flags:
        quality_status = "critical_invalid_tvl"
    elif "missing_apy" in flags:
        quality_status = "warning_missing_apy"
    elif "extreme_apy" in flags:
        quality_status = "warning_extreme_apy"
    elif "apy_jump" in flags:
        quality_status = "warning_apy_jump"
    elif "high_volatility" in flags:
        quality_status = "warning_high_volatility"
    elif "low_liquidity" in flags:
        quality_status = "warning_low_liquidity"
    else:
        quality_status = source_quality_status

    if "invalid_tvl" in flags or "extreme_apy" in flags or score < 60:
        risk_level = "high"
    elif flags.intersection({"apy_jump", "high_volatility", "low_liquidity"}) or score < 85:
        risk_level = "medium"
    else:
        risk_level = "low"

    return quality_status, score, risk_level


def classify_pool_health_signal(row: EnrichedYieldSnapshotRecord) -> str:
    """Классифицировать текущее состояние пула для операционной витрины."""

    if row.quality_status.startswith("critical") or row.quality_score < 60:
        return "needs_review"
    if row.apy_total is None:
        return "missing_yield"
    if row.tvl_usd is not None and row.tvl_usd < LOW_LIQUIDITY_TVL_USD:
        return "illiquid"
    if (
        row.apy_total >= HIGH_YIELD_APY_THRESHOLD
        and row.quality_score >= 85
        and (row.apy_volatility_7d or 0.0) <= HIGH_VOLATILITY_THRESHOLD
    ):
        return "high_yield"
    if (row.apy_volatility_7d or 0.0) > HIGH_VOLATILITY_THRESHOLD:
        return "volatile"
    return "stable"


def calculate_opportunity_score(row: EnrichedYieldSnapshotRecord) -> float:
    """Рассчитать интерпретируемый score привлекательности пула."""

    apy_total = max(row.apy_total or 0.0, 0.0)
    # APY выше 15% на устойчивой основе уже выдающийся результат для DeFi-пула,
    # поэтому насыщаем компонент APY на этом пороге.
    apy_component = min(apy_total, 15.0) / 15.0 * 35.0

    quality_component = row.quality_score / 100.0 * 30.0

    if row.tvl_usd is None or row.tvl_usd <= 0:
        liquidity_component = 0.0
    else:
        # 1k USD -> 0 баллов, 1m+ USD -> максимум.
        liquidity_component = min(max(log10(row.tvl_usd) - 3.0, 0.0), 3.0) / 3.0 * 15.0

    volatility = row.apy_volatility_7d or 0.0
    stability_component = max(0.0, 10.0 - min(volatility, 20.0) / 2.0)

    stablecoin_bonus = 5.0 if row.stablecoin else 0.0
    trend_penalty = (
        5.0
        if (row.apy_delta_prev is not None and abs(row.apy_delta_prev) > 15.0)
        else 0.0
    )
    risk_penalty = {"low": 0.0, "medium": 8.0, "high": 18.0}[row.risk_level]

    score = (
        apy_component
        + quality_component
        + liquidity_component
        + stability_component
        + stablecoin_bonus
        - trend_penalty
        - risk_penalty
    )
    return round(max(0.0, min(score, 100.0)), 2)


def classify_opportunity_bucket(score: float) -> str:
    """Классифицировать пул по итоговому opportunity score."""

    if score >= 75.0:
        return "core"
    if score >= 55.0:
        return "promising"
    if score >= 35.0:
        return "speculative"
    return "watchlist"


def _rounded_mean(values: Iterable[float | None], *, digits: int = 6) -> float | None:
    numeric_values = [float(value) for value in values if value is not None]
    if not numeric_values:
        return None
    return round(fmean(numeric_values), digits)


def _rounded_volatility(values: Iterable[float | None], *, digits: int = 6) -> float | None:
    numeric_values = [float(value) for value in values if value is not None]
    if len(numeric_values) < 2:
        return None
    return round(float(pstdev(numeric_values)), digits)


def _rounded_delta(
    *,
    current: float | None,
    previous: float | None,
    digits: int = 6,
) -> float | None:
    if current is None or previous is None:
        return None
    return round(float(current - previous), digits)
