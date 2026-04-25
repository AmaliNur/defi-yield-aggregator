"""Типизированные модели для извлечения и нормализации данных DeFiLlama."""

from __future__ import annotations

from datetime import UTC, datetime
from typing import Any

from pydantic import BaseModel, ConfigDict, Field, field_validator

from defi_yield_aggregator.utils.ids import make_canonical_pool_id
from defi_yield_aggregator.utils.strings import slugify


class DefiLlamaPoolRecord(BaseModel):
    """Подмножество yield-payload'а DeFiLlama, используемое в проекте.

    Внешний API может возвращать существенно больше полей. Для MVP-хранилища
    сохраняются только те атрибуты, которые нужны для нормализации,
    построения справочников и загрузки аналитических снимков.
    """

    model_config = ConfigDict(populate_by_name=True, extra="ignore")

    source_pool_id: str = Field(alias="pool")
    chain_name: str = Field(alias="chain")
    protocol_name: str = Field(alias="project")
    symbol: str | None = None
    tvl_usd: float | None = Field(default=None, alias="tvlUsd")
    apy_total_reported: float | None = Field(default=None, alias="apy")
    apy_base: float | None = Field(default=None, alias="apyBase")
    apy_reward: float | None = Field(default=None, alias="apyReward")
    reward_tokens: list[str] = Field(default_factory=list, alias="rewardTokens")
    underlying_tokens: list[str] = Field(default_factory=list, alias="underlyingTokens")
    stablecoin: bool | None = None
    exposure: str | None = None
    category: str | None = None

    @field_validator("reward_tokens", "underlying_tokens", mode="before")
    @classmethod
    def normalize_optional_token_lists(cls, value: object) -> object:
        """Нормализовать null-значения списков токенов из внешнего API.

        DeFiLlama иногда возвращает rewardTokens/underlyingTokens = null.
        Для внутренней модели проекта такие значения безопасно приводятся
        к пустому списку, чтобы extractor не падал на валидации.
        """

        return [] if value is None else value

    @property
    def protocol_slug(self) -> str:
        return slugify(self.protocol_name)

    @property
    def chain_slug(self) -> str:
        return slugify(self.chain_name)

    @property
    def pool_type(self) -> str:
        return slugify(self.category or self.exposure or "unknown")

    @property
    def canonical_pool_id(self) -> str:
        return make_canonical_pool_id(
            source_name="defillama",
            source_pool_id=self.source_pool_id,
            protocol_name=self.protocol_name,
            chain_name=self.chain_name,
            symbol=self.symbol,
        )

    def effective_apy_total(self) -> float | None:
        """Выбрать итоговое значение APY из доступных полей.

        Порядок приоритета:
        1. Итоговый APY, напрямую переданный внешним источником.
        2. Производное значение APY, рассчитанное как сумма base и reward.
        """

        if self.apy_total_reported is not None:
            return self.apy_total_reported

        components = [value for value in (self.apy_base, self.apy_reward) if value is not None]
        if not components:
            return None
        return round(float(sum(components)), 6)


class ExtractBatch(BaseModel):
    """Пакет данных одного extractor-run, проходящий через граф asset'ов Dagster."""

    model_config = ConfigDict(arbitrary_types_allowed=True)

    run_id: str
    source_name: str
    endpoint_name: str
    extracted_at: datetime
    records: list[DefiLlamaPoolRecord]
    raw_payload: dict[str, Any]

    @classmethod
    def empty(cls) -> ExtractBatch:
        """Создать пустой пакет для защитных fallback-сценариев."""

        return cls(
            run_id="manual-empty",
            source_name="defillama",
            endpoint_name="pools",
            extracted_at=datetime.now(UTC),
            records=[],
            raw_payload={"status": "empty", "data": []},
        )


class ProtocolRecord(BaseModel):
    protocol_slug: str
    protocol_name: str
    category: str | None
    updated_at: datetime


class ChainRecord(BaseModel):
    chain_slug: str
    chain_name: str
    updated_at: datetime


class PoolRecord(BaseModel):
    pool_id: str
    source_name: str
    source_pool_id: str
    protocol_slug: str
    chain_slug: str
    symbol: str | None
    pool_type: str
    underlying_tokens: list[str]
    reward_tokens: list[str]
    stablecoin: bool | None
    exposure: str | None
    updated_at: datetime


class YieldSnapshotRecord(BaseModel):
    snapshot_ts: datetime
    pool_id: str
    tvl_usd: float | None
    apy_base: float | None
    apy_reward: float | None
    apy_total: float | None
    source_name: str
    extracted_at: datetime
    quality_status: str


class YieldSnapshotEnrichmentInput(BaseModel):
    snapshot_ts: datetime
    pool_id: str
    protocol_slug: str
    chain_slug: str
    symbol: str | None
    pool_type: str | None
    stablecoin: bool | None
    exposure: str | None
    tvl_usd: float | None
    apy_base: float | None
    apy_reward: float | None
    apy_total: float | None
    source_name: str
    extracted_at: datetime
    quality_status: str


class EnrichedYieldSnapshotRecord(BaseModel):
    snapshot_ts: datetime
    pool_id: str
    protocol_slug: str
    chain_slug: str
    symbol: str | None
    pool_type: str | None
    stablecoin: bool | None
    exposure: str | None
    tvl_usd: float | None
    apy_base: float | None
    apy_reward: float | None
    apy_total: float | None
    source_name: str
    extracted_at: datetime
    source_quality_status: str
    quality_status: str
    quality_score: int
    apy_delta_prev: float | None
    tvl_delta_prev: float | None
    apy_avg_24h: float | None
    apy_avg_7d: float | None
    tvl_avg_7d: float | None
    apy_volatility_7d: float | None
    observations_7d: int
    risk_level: str


class PoolHealthSignalRecord(BaseModel):
    pool_id: str
    snapshot_ts: datetime
    protocol_slug: str
    chain_slug: str
    symbol: str | None
    pool_type: str | None
    stablecoin: bool | None
    tvl_usd: float | None
    apy_total: float | None
    quality_status: str
    quality_score: int
    risk_level: str
    health_signal: str


class PoolOpportunityRecord(BaseModel):
    pool_id: str
    snapshot_ts: datetime
    protocol_slug: str
    chain_slug: str
    symbol: str | None
    pool_type: str | None
    stablecoin: bool | None
    tvl_usd: float | None
    apy_total: float | None
    apy_base: float | None
    apy_reward: float | None
    apy_avg_7d: float | None
    apy_delta_prev: float | None
    apy_volatility_7d: float | None
    quality_status: str
    quality_score: int
    risk_level: str
    opportunity_score: float
    opportunity_bucket: str
