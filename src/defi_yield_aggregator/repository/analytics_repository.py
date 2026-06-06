"""Запись данных в базу и пересборка витрин."""

from __future__ import annotations

import json
from collections.abc import Iterable
from datetime import UTC, datetime

from sqlalchemy import bindparam, text
from sqlalchemy.engine import Engine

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
from defi_yield_aggregator.models.sources import SourceContextRecord


class AnalyticsRepository:
    """Работает с SQL-таблицами проекта."""

    def __init__(self, engine: Engine) -> None:
        self._engine = engine

    def insert_raw_payload(self, batch: ExtractBatch) -> None:
        """Сохранить сырой ответ источника."""

        payload_hash = batch.raw_payload.get("payload_hash", "")
        statement = text(
            """
            INSERT INTO raw.defillama_pool_payloads (
                run_id,
                source_name,
                endpoint_name,
                extracted_at,
                payload_hash,
                payload_json
            )
            SELECT
                :run_id,
                :source_name,
                :endpoint_name,
                :extracted_at,
                :payload_hash,
                CAST(:payload_json AS JSONB)
            WHERE NOT EXISTS (
                SELECT 1
                FROM raw.defillama_pool_payloads
                WHERE source_name = :source_name
                  AND endpoint_name = :endpoint_name
                  AND payload_hash = :payload_hash
            )
            """
        )

        with self._engine.begin() as connection:
            connection.execute(
                statement,
                {
                    "run_id": batch.run_id,
                    "source_name": batch.source_name,
                    "endpoint_name": batch.endpoint_name,
                    "extracted_at": batch.extracted_at,
                    "payload_hash": payload_hash,
                    "payload_json": json.dumps(batch.raw_payload),
                },
            )

    def upsert_source_context(self, record: SourceContextRecord) -> None:
        """Сохранить статус проверочного источника."""

        self.upsert_data_freshness(
            source_name=record.source_name,
            extracted_at=record.extracted_at,
            record_count=record.record_count,
            status=record.status,
            details={
                "endpoint_name": record.endpoint_name,
                **record.details,
            },
        )

    def upsert_protocols(self, protocols: Iterable[ProtocolRecord]) -> int:
        rows = self._dedupe_rows(
            [record.model_dump() for record in protocols],
            key_fields=("protocol_slug",),
        )
        if not rows:
            return 0

        statement = text(
            """
            INSERT INTO stg.protocols (protocol_slug, protocol_name, category, updated_at)
            VALUES (:protocol_slug, :protocol_name, :category, :updated_at)
            ON CONFLICT (protocol_slug) DO UPDATE SET
                protocol_name = EXCLUDED.protocol_name,
                category = EXCLUDED.category,
                updated_at = EXCLUDED.updated_at
            """
        )
        with self._engine.begin() as connection:
            connection.execute(statement, rows)
        return len(rows)

    def upsert_chains(self, chains: Iterable[ChainRecord]) -> int:
        rows = self._dedupe_rows(
            [record.model_dump() for record in chains],
            key_fields=("chain_slug",),
        )
        if not rows:
            return 0

        statement = text(
            """
            INSERT INTO stg.chains (chain_slug, chain_name, updated_at)
            VALUES (:chain_slug, :chain_name, :updated_at)
            ON CONFLICT (chain_slug) DO UPDATE SET
                chain_name = EXCLUDED.chain_name,
                updated_at = EXCLUDED.updated_at
            """
        )
        with self._engine.begin() as connection:
            connection.execute(statement, rows)
        return len(rows)

    def upsert_pools(self, pools: Iterable[PoolRecord]) -> int:
        rows = self._dedupe_rows(
            [self._serialize_json_fields(record.model_dump()) for record in pools],
            key_fields=("source_name", "source_pool_id"),
        )
        if not rows:
            return 0

        statement = text(
            """
            INSERT INTO stg.pools (
                pool_id,
                source_name,
                source_pool_id,
                protocol_slug,
                chain_slug,
                symbol,
                pool_type,
                underlying_tokens,
                reward_tokens,
                stablecoin,
                exposure,
                updated_at
            ) VALUES (
                :pool_id,
                :source_name,
                :source_pool_id,
                :protocol_slug,
                :chain_slug,
                :symbol,
                :pool_type,
                CAST(:underlying_tokens AS JSONB),
                CAST(:reward_tokens AS JSONB),
                :stablecoin,
                :exposure,
                :updated_at
            )
            ON CONFLICT (source_name, source_pool_id) DO UPDATE SET
                protocol_slug = EXCLUDED.protocol_slug,
                chain_slug = EXCLUDED.chain_slug,
                symbol = EXCLUDED.symbol,
                pool_type = EXCLUDED.pool_type,
                underlying_tokens = EXCLUDED.underlying_tokens,
                reward_tokens = EXCLUDED.reward_tokens,
                stablecoin = EXCLUDED.stablecoin,
                exposure = EXCLUDED.exposure,
                updated_at = EXCLUDED.updated_at
            """
        )
        with self._engine.begin() as connection:
            connection.execute(statement, rows)
        return len(rows)

    def get_pool_id_mapping(
        self,
        *,
        source_name: str,
        source_pool_ids: Iterable[str],
    ) -> dict[str, str]:
        """Вернуть уже известные pool_id."""

        unique_source_pool_ids = list(dict.fromkeys(source_pool_ids))
        if not unique_source_pool_ids:
            return {}

        statement = text(
            """
            SELECT source_pool_id, pool_id
            FROM stg.pools
            WHERE source_name = :source_name
              AND source_pool_id IN :source_pool_ids
            """
        ).bindparams(bindparam("source_pool_ids", expanding=True))

        with self._engine.begin() as connection:
            rows = connection.execute(
                statement,
                {
                    "source_name": source_name,
                    "source_pool_ids": unique_source_pool_ids,
                },
            )
            return {row.source_pool_id: row.pool_id for row in rows}

    def upsert_yield_snapshots(self, snapshots: Iterable[YieldSnapshotRecord]) -> int:
        rows = self._dedupe_rows(
            [record.model_dump() for record in snapshots],
            key_fields=("snapshot_ts", "pool_id"),
        )
        if not rows:
            return 0

        statement = text(
            """
            INSERT INTO stg.yield_snapshots (
                snapshot_ts,
                pool_id,
                tvl_usd,
                apy_base,
                apy_reward,
                apy_total,
                source_name,
                extracted_at,
                quality_status
            ) VALUES (
                :snapshot_ts,
                :pool_id,
                :tvl_usd,
                :apy_base,
                :apy_reward,
                :apy_total,
                :source_name,
                :extracted_at,
                :quality_status
            )
            ON CONFLICT (snapshot_ts, pool_id) DO UPDATE SET
                tvl_usd = EXCLUDED.tvl_usd,
                apy_base = EXCLUDED.apy_base,
                apy_reward = EXCLUDED.apy_reward,
                apy_total = EXCLUDED.apy_total,
                source_name = EXCLUDED.source_name,
                extracted_at = EXCLUDED.extracted_at,
                quality_status = EXCLUDED.quality_status
            """
        )
        with self._engine.begin() as connection:
            connection.execute(statement, rows)
        return len(rows)

    def get_yield_snapshot_enrichment_inputs(self) -> list[YieldSnapshotEnrichmentInput]:
        """Вернуть данные для расчета обогащенного слоя."""

        statement = text(
            """
            SELECT
                ys.snapshot_ts,
                ys.pool_id,
                p.protocol_slug,
                p.chain_slug,
                p.symbol,
                p.pool_type,
                p.stablecoin,
                p.exposure,
                ys.tvl_usd,
                ys.apy_base,
                ys.apy_reward,
                ys.apy_total,
                ys.source_name,
                ys.extracted_at,
                ys.quality_status
            FROM stg.yield_snapshots AS ys
            INNER JOIN stg.pools AS p
                ON p.pool_id = ys.pool_id
            ORDER BY ys.pool_id, ys.snapshot_ts
            """
        )

        with self._engine.begin() as connection:
            rows = connection.execute(statement)
            return [
                YieldSnapshotEnrichmentInput.model_validate(dict(row._mapping))
                for row in rows
            ]

    def replace_yield_snapshots_enriched(
        self,
        snapshots: Iterable[EnrichedYieldSnapshotRecord],
    ) -> int:
        rows = self._dedupe_rows(
            [record.model_dump() for record in snapshots],
            key_fields=("snapshot_ts", "pool_id"),
        )

        delete_statement = text("TRUNCATE TABLE int.yield_snapshots_enriched")
        insert_statement = text(
            """
            INSERT INTO int.yield_snapshots_enriched (
                snapshot_ts,
                pool_id,
                protocol_slug,
                chain_slug,
                symbol,
                pool_type,
                stablecoin,
                exposure,
                tvl_usd,
                apy_base,
                apy_reward,
                apy_total,
                source_name,
                extracted_at,
                source_quality_status,
                quality_status,
                quality_score,
                apy_delta_prev,
                tvl_delta_prev,
                apy_avg_24h,
                apy_avg_7d,
                tvl_avg_7d,
                apy_volatility_7d,
                observations_7d,
                risk_level,
                updated_at
            ) VALUES (
                :snapshot_ts,
                :pool_id,
                :protocol_slug,
                :chain_slug,
                :symbol,
                :pool_type,
                :stablecoin,
                :exposure,
                :tvl_usd,
                :apy_base,
                :apy_reward,
                :apy_total,
                :source_name,
                :extracted_at,
                :source_quality_status,
                :quality_status,
                :quality_score,
                :apy_delta_prev,
                :tvl_delta_prev,
                :apy_avg_24h,
                :apy_avg_7d,
                :tvl_avg_7d,
                :apy_volatility_7d,
                :observations_7d,
                :risk_level,
                NOW()
            )
            """
        )

        with self._engine.begin() as connection:
            connection.execute(delete_statement)
            if rows:
                connection.execute(insert_statement, rows)
        return len(rows)

    def rebuild_yield_snapshots_enriched(self, *, lookback_days: int) -> dict[str, int]:
        """Пересобрать enrichment в SQL без загрузки всей истории в Python."""

        bounded_lookback_days = max(1, lookback_days)
        delete_statement = text("TRUNCATE TABLE int.yield_snapshots_enriched")
        insert_statement = text(
            """
            WITH latest_snapshot AS (
                SELECT MAX(snapshot_ts) AS max_snapshot_ts
                FROM stg.yield_snapshots
            ),
            base AS (
                SELECT
                    ys.snapshot_ts,
                    ys.pool_id,
                    p.protocol_slug,
                    p.chain_slug,
                    p.symbol,
                    p.pool_type,
                    p.stablecoin,
                    p.exposure,
                    ys.tvl_usd,
                    ys.apy_base,
                    ys.apy_reward,
                    ys.apy_total,
                    ys.source_name,
                    ys.extracted_at,
                    ys.quality_status AS source_quality_status
                FROM stg.yield_snapshots AS ys
                INNER JOIN stg.pools AS p
                    ON p.pool_id = ys.pool_id
                CROSS JOIN latest_snapshot AS latest
                WHERE latest.max_snapshot_ts IS NULL
                   OR ys.snapshot_ts >= latest.max_snapshot_ts - (:lookback_days * INTERVAL '1 day')
            ),
            metrics AS (
                SELECT
                    base.*,
                    ROUND(
                        (
                            base.apy_total
                            - LAG(base.apy_total) OVER (
                                PARTITION BY base.pool_id
                                ORDER BY base.snapshot_ts
                            )
                        ),
                        6
                    ) AS apy_delta_prev,
                    ROUND(
                        (
                            base.tvl_usd
                            - LAG(base.tvl_usd) OVER (
                                PARTITION BY base.pool_id
                                ORDER BY base.snapshot_ts
                            )
                        ),
                        4
                    ) AS tvl_delta_prev,
                    ROUND(
                        AVG(base.apy_total) OVER (
                            PARTITION BY base.pool_id
                            ORDER BY base.snapshot_ts
                            RANGE BETWEEN INTERVAL '1 day' PRECEDING AND CURRENT ROW
                        ),
                        6
                    ) AS apy_avg_24h,
                    ROUND(
                        AVG(base.apy_total) OVER (
                            PARTITION BY base.pool_id
                            ORDER BY base.snapshot_ts
                            RANGE BETWEEN INTERVAL '7 days' PRECEDING AND CURRENT ROW
                        ),
                        6
                    ) AS apy_avg_7d,
                    ROUND(
                        AVG(base.tvl_usd) OVER (
                            PARTITION BY base.pool_id
                            ORDER BY base.snapshot_ts
                            RANGE BETWEEN INTERVAL '7 days' PRECEDING AND CURRENT ROW
                        ),
                        4
                    ) AS tvl_avg_7d,
                    CASE
                        WHEN COUNT(base.apy_total) OVER (
                            PARTITION BY base.pool_id
                            ORDER BY base.snapshot_ts
                            RANGE BETWEEN INTERVAL '7 days' PRECEDING AND CURRENT ROW
                        ) < 2
                            THEN NULL
                        ELSE ROUND(
                            STDDEV_POP(base.apy_total) OVER (
                                PARTITION BY base.pool_id
                                ORDER BY base.snapshot_ts
                                RANGE BETWEEN INTERVAL '7 days' PRECEDING AND CURRENT ROW
                            ),
                            6
                        )
                    END AS apy_volatility_7d,
                    (
                        COUNT(*) OVER (
                            PARTITION BY base.pool_id
                            ORDER BY base.snapshot_ts
                            RANGE BETWEEN INTERVAL '7 days' PRECEDING AND CURRENT ROW
                        )
                    )::INTEGER AS observations_7d
                FROM base
            ),
            scored AS (
                SELECT
                    metrics.*,
                    GREATEST(
                        0,
                        100 - (
                            CASE
                                WHEN metrics.tvl_usd IS NULL OR metrics.tvl_usd <= 0 THEN 45
                                WHEN metrics.tvl_usd < :low_liquidity_tvl_usd THEN 10
                                ELSE 0
                            END
                            + CASE
                                WHEN metrics.apy_total IS NULL THEN 30
                                ELSE
                                    CASE
                                        WHEN ABS(metrics.apy_total) > :extreme_apy_threshold
                                        THEN 25
                                        ELSE 0
                                    END
                                    + CASE
                                        WHEN ABS(metrics.apy_delta_prev) > :apy_jump_threshold
                                        THEN 15
                                        ELSE 0
                                    END
                                    + CASE
                                        WHEN metrics.apy_volatility_7d > :high_volatility_threshold
                                        THEN 10
                                        ELSE 0
                                    END
                            END
                        )
                    )::INTEGER AS quality_score
                FROM metrics
            )
            INSERT INTO int.yield_snapshots_enriched (
                snapshot_ts,
                pool_id,
                protocol_slug,
                chain_slug,
                symbol,
                pool_type,
                stablecoin,
                exposure,
                tvl_usd,
                apy_base,
                apy_reward,
                apy_total,
                source_name,
                extracted_at,
                source_quality_status,
                quality_status,
                quality_score,
                apy_delta_prev,
                tvl_delta_prev,
                apy_avg_24h,
                apy_avg_7d,
                tvl_avg_7d,
                apy_volatility_7d,
                observations_7d,
                risk_level,
                updated_at
            )
            SELECT
                scored.snapshot_ts,
                scored.pool_id,
                scored.protocol_slug,
                scored.chain_slug,
                scored.symbol,
                scored.pool_type,
                scored.stablecoin,
                scored.exposure,
                scored.tvl_usd,
                scored.apy_base,
                scored.apy_reward,
                scored.apy_total,
                scored.source_name,
                scored.extracted_at,
                scored.source_quality_status,
                CASE
                    WHEN scored.tvl_usd IS NULL OR scored.tvl_usd <= 0
                        THEN 'critical_invalid_tvl'
                    WHEN scored.apy_total IS NULL
                        THEN 'warning_missing_apy'
                    WHEN ABS(scored.apy_total) > :extreme_apy_threshold
                        THEN 'warning_extreme_apy'
                    WHEN ABS(scored.apy_delta_prev) > :apy_jump_threshold
                        THEN 'warning_apy_jump'
                    WHEN scored.apy_volatility_7d > :high_volatility_threshold
                        THEN 'warning_high_volatility'
                    WHEN scored.tvl_usd < :low_liquidity_tvl_usd
                        THEN 'warning_low_liquidity'
                    ELSE scored.source_quality_status
                END AS quality_status,
                scored.quality_score,
                scored.apy_delta_prev,
                scored.tvl_delta_prev,
                scored.apy_avg_24h,
                scored.apy_avg_7d,
                scored.tvl_avg_7d,
                scored.apy_volatility_7d,
                scored.observations_7d,
                CASE
                    WHEN scored.tvl_usd IS NULL
                        OR scored.tvl_usd <= 0
                        OR ABS(scored.apy_total) > :extreme_apy_threshold
                        OR scored.quality_score < 60
                        THEN 'high'
                    WHEN scored.tvl_usd < :low_liquidity_tvl_usd
                        OR ABS(scored.apy_delta_prev) > :apy_jump_threshold
                        OR scored.apy_volatility_7d > :high_volatility_threshold
                        OR scored.quality_score < 85
                        THEN 'medium'
                    ELSE 'low'
                END AS risk_level,
                NOW()
            FROM scored
            """
        )
        summary_statement = text(
            """
            SELECT
                COUNT(*)::INTEGER AS row_count,
                COUNT(*) FILTER (WHERE risk_level = 'high')::INTEGER AS high_risk_count,
                COUNT(DISTINCT pool_id)::INTEGER AS pool_count
            FROM int.yield_snapshots_enriched
            """
        )
        parameters = {
            "lookback_days": bounded_lookback_days,
            "low_liquidity_tvl_usd": 10_000.0,
            "extreme_apy_threshold": 100.0,
            "apy_jump_threshold": 15.0,
            "high_volatility_threshold": 10.0,
        }

        with self._engine.begin() as connection:
            connection.execute(delete_statement)
            connection.execute(insert_statement, parameters)
            summary = connection.execute(summary_statement).one()

        return {
            "row_count": int(summary.row_count),
            "high_risk_count": int(summary.high_risk_count),
            "pool_count": int(summary.pool_count),
        }

    def get_latest_enriched_snapshots(self) -> list[EnrichedYieldSnapshotRecord]:
        """Вернуть последнее состояние каждого пула."""

        statement = text(
            """
            SELECT DISTINCT ON (pool_id)
                snapshot_ts,
                pool_id,
                protocol_slug,
                chain_slug,
                symbol,
                pool_type,
                stablecoin,
                exposure,
                tvl_usd,
                apy_base,
                apy_reward,
                apy_total,
                source_name,
                extracted_at,
                source_quality_status,
                quality_status,
                quality_score,
                apy_delta_prev,
                tvl_delta_prev,
                apy_avg_24h,
                apy_avg_7d,
                tvl_avg_7d,
                apy_volatility_7d,
                observations_7d,
                risk_level
            FROM int.yield_snapshots_enriched
            ORDER BY pool_id, snapshot_ts DESC
            """
        )

        with self._engine.begin() as connection:
            rows = connection.execute(statement)
            return [
                EnrichedYieldSnapshotRecord.model_validate(dict(row._mapping))
                for row in rows
            ]

    def replace_pool_health_signals(
        self,
        signals: Iterable[PoolHealthSignalRecord],
    ) -> int:
        rows = self._dedupe_rows(
            [record.model_dump() for record in signals],
            key_fields=("pool_id",),
        )

        delete_statement = text("TRUNCATE TABLE mart.pool_health_signals")
        insert_statement = text(
            """
            INSERT INTO mart.pool_health_signals (
                pool_id,
                snapshot_ts,
                protocol_slug,
                chain_slug,
                symbol,
                pool_type,
                stablecoin,
                tvl_usd,
                apy_total,
                quality_status,
                quality_score,
                risk_level,
                health_signal,
                updated_at
            ) VALUES (
                :pool_id,
                :snapshot_ts,
                :protocol_slug,
                :chain_slug,
                :symbol,
                :pool_type,
                :stablecoin,
                :tvl_usd,
                :apy_total,
                :quality_status,
                :quality_score,
                :risk_level,
                :health_signal,
                NOW()
            )
            """
        )

        with self._engine.begin() as connection:
            connection.execute(delete_statement)
            if rows:
                connection.execute(insert_statement, rows)
        return len(rows)

    def replace_pool_opportunities_latest(
        self,
        opportunities: Iterable[PoolOpportunityRecord],
    ) -> int:
        rows = self._dedupe_rows(
            [record.model_dump() for record in opportunities],
            key_fields=("pool_id",),
        )

        delete_statement = text("TRUNCATE TABLE mart.pool_opportunities_latest")
        insert_statement = text(
            """
            INSERT INTO mart.pool_opportunities_latest (
                pool_id,
                snapshot_ts,
                protocol_slug,
                chain_slug,
                symbol,
                pool_type,
                stablecoin,
                tvl_usd,
                apy_total,
                apy_base,
                apy_reward,
                apy_avg_7d,
                apy_delta_prev,
                apy_volatility_7d,
                quality_status,
                quality_score,
                risk_level,
                opportunity_score,
                opportunity_bucket,
                updated_at
            ) VALUES (
                :pool_id,
                :snapshot_ts,
                :protocol_slug,
                :chain_slug,
                :symbol,
                :pool_type,
                :stablecoin,
                :tvl_usd,
                :apy_total,
                :apy_base,
                :apy_reward,
                :apy_avg_7d,
                :apy_delta_prev,
                :apy_volatility_7d,
                :quality_status,
                :quality_score,
                :risk_level,
                :opportunity_score,
                :opportunity_bucket,
                NOW()
            )
            """
        )

        with self._engine.begin() as connection:
            connection.execute(delete_statement)
            if rows:
                connection.execute(insert_statement, rows)
        return len(rows)

    def rebuild_pool_latest(self) -> int:
        """Пересобрать витрину текущих пулов."""

        delete_statement = text("TRUNCATE TABLE mart.pool_latest")
        insert_statement = text(
            """
            INSERT INTO mart.pool_latest (
                pool_id,
                snapshot_ts,
                protocol_slug,
                chain_slug,
                symbol,
                pool_type,
                stablecoin,
                tvl_usd,
                apy_base,
                apy_reward,
                apy_total,
                quality_status,
                quality_score,
                risk_level,
                updated_at
            )
            SELECT DISTINCT ON (ie.pool_id)
                ie.pool_id,
                ie.snapshot_ts,
                ie.protocol_slug,
                ie.chain_slug,
                ie.symbol,
                ie.pool_type,
                ie.stablecoin,
                ie.tvl_usd,
                ie.apy_base,
                ie.apy_reward,
                ie.apy_total,
                ie.quality_status,
                ie.quality_score,
                ie.risk_level,
                NOW()
            FROM int.yield_snapshots_enriched AS ie
            ORDER BY ie.pool_id, ie.snapshot_ts DESC
            """
        )

        count_statement = text("SELECT COUNT(*) FROM mart.pool_latest")

        with self._engine.begin() as connection:
            connection.execute(delete_statement)
            connection.execute(insert_statement)
            return int(connection.execute(count_statement).scalar_one())

    def rebuild_protocol_yield_daily(self) -> int:
        """Пересобрать дневные итоги по протоколам."""

        delete_statement = text("TRUNCATE TABLE mart.protocol_yield_daily")
        insert_statement = text(
            """
            INSERT INTO mart.protocol_yield_daily (
                snapshot_date,
                protocol_slug,
                chain_slug,
                pool_count,
                stablecoin_pool_count,
                avg_tvl_usd,
                avg_apy_total,
                avg_apy_total_capped,
                median_apy_total,
                max_apy_total,
                min_apy_total,
                avg_quality_score,
                high_risk_pool_count,
                low_risk_pool_count,
                last_snapshot_ts
            )
            SELECT
                DATE(ie.snapshot_ts AT TIME ZONE 'UTC') AS snapshot_date,
                ie.protocol_slug,
                ie.chain_slug,
                COUNT(DISTINCT ie.pool_id) AS pool_count,
                COUNT(DISTINCT ie.pool_id)
                    FILTER (WHERE ie.stablecoin IS TRUE) AS stablecoin_pool_count,
                AVG(ie.tvl_usd) AS avg_tvl_usd,
                AVG(ie.apy_total) AS avg_apy_total,
                AVG(LEAST(COALESCE(ie.apy_total, 0), 100.0)) AS avg_apy_total_capped,
                PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY ie.apy_total) AS median_apy_total,
                MAX(ie.apy_total) AS max_apy_total,
                MIN(ie.apy_total) AS min_apy_total,
                AVG(ie.quality_score) AS avg_quality_score,
                COUNT(DISTINCT ie.pool_id)
                    FILTER (WHERE ie.risk_level = 'high') AS high_risk_pool_count,
                COUNT(DISTINCT ie.pool_id)
                    FILTER (WHERE ie.risk_level = 'low') AS low_risk_pool_count,
                MAX(ie.snapshot_ts) AS last_snapshot_ts
            FROM int.yield_snapshots_enriched AS ie
            GROUP BY 1, 2, 3
            """
        )
        count_statement = text("SELECT COUNT(*) FROM mart.protocol_yield_daily")

        with self._engine.begin() as connection:
            connection.execute(delete_statement)
            connection.execute(insert_statement)
            return int(connection.execute(count_statement).scalar_one())

    def rebuild_pool_yield_daily(self) -> int:
        """Пересобрать дневные итоги по пулам."""

        delete_statement = text("TRUNCATE TABLE mart.pool_yield_daily")
        insert_statement = text(
            """
            INSERT INTO mart.pool_yield_daily (
                snapshot_date,
                pool_id,
                protocol_slug,
                chain_slug,
                avg_tvl_usd,
                avg_apy_base,
                avg_apy_reward,
                avg_apy_total,
                avg_quality_score,
                max_apy_total,
                min_apy_total,
                last_snapshot_ts,
                observations_count
            )
            SELECT
                DATE(ie.snapshot_ts AT TIME ZONE 'UTC') AS snapshot_date,
                ie.pool_id,
                ie.protocol_slug,
                ie.chain_slug,
                AVG(ie.tvl_usd) AS avg_tvl_usd,
                AVG(ie.apy_base) AS avg_apy_base,
                AVG(ie.apy_reward) AS avg_apy_reward,
                AVG(ie.apy_total) AS avg_apy_total,
                AVG(ie.quality_score) AS avg_quality_score,
                MAX(ie.apy_total) AS max_apy_total,
                MIN(ie.apy_total) AS min_apy_total,
                MAX(ie.snapshot_ts) AS last_snapshot_ts,
                COUNT(*) AS observations_count
            FROM int.yield_snapshots_enriched AS ie
            GROUP BY 1, 2, 3, 4
            """
        )
        count_statement = text("SELECT COUNT(*) FROM mart.pool_yield_daily")

        with self._engine.begin() as connection:
            connection.execute(delete_statement)
            connection.execute(insert_statement)
            return int(connection.execute(count_statement).scalar_one())

    def upsert_data_freshness(
        self,
        *,
        source_name: str,
        extracted_at: datetime,
        record_count: int,
        status: str,
        details: dict[str, object] | None = None,
    ) -> None:
        """Обновить статус свежести источника."""

        current_time = datetime.now(UTC)
        lag_minutes = int((current_time - extracted_at).total_seconds() // 60)
        statement = text(
            """
            INSERT INTO mart.data_freshness (
                source_name,
                status,
                extracted_at,
                record_count,
                lag_minutes,
                details,
                updated_at
            ) VALUES (
                :source_name,
                :status,
                :extracted_at,
                :record_count,
                :lag_minutes,
                CAST(:details AS JSONB),
                NOW()
            )
            ON CONFLICT (source_name) DO UPDATE SET
                status = EXCLUDED.status,
                extracted_at = EXCLUDED.extracted_at,
                record_count = EXCLUDED.record_count,
                lag_minutes = EXCLUDED.lag_minutes,
                details = EXCLUDED.details,
                updated_at = NOW()
            """
        )

        with self._engine.begin() as connection:
            connection.execute(
                statement,
                {
                    "source_name": source_name,
                    "status": status,
                    "extracted_at": extracted_at,
                    "record_count": record_count,
                    "lag_minutes": lag_minutes,
                    "details": json.dumps(details or {}),
                },
            )

    @staticmethod
    def _serialize_json_fields(row: dict[str, object]) -> dict[str, object]:
        serialized = dict(row)
        serialized["underlying_tokens"] = json.dumps(serialized["underlying_tokens"])
        serialized["reward_tokens"] = json.dumps(serialized["reward_tokens"])
        return serialized

    @staticmethod
    def _dedupe_rows(
        rows: Iterable[dict[str, object]],
        *,
        key_fields: tuple[str, ...],
    ) -> list[dict[str, object]]:
        deduped: dict[tuple[object, ...], dict[str, object]] = {}
        for row in rows:
            deduped[tuple(row[field] for field in key_fields)] = row
        return list(deduped.values())
