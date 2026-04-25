"""Сервисы записи данных и пересборки витрин аналитического хранилища.

Repository-слой инкапсулирует весь SQL, чтобы функции Dagster assets
оставались компактными, читаемыми и сфокусированными на оркестрации.
"""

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
    """Repository, отвечающий за запись данных и обновление витрин."""

    def __init__(self, engine: Engine) -> None:
        self._engine = engine

    def insert_raw_payload(self, batch: ExtractBatch) -> None:
        """Сохранить сырой ответ extractor-а для трассируемости и повторной обработки."""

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
        """Сохранить состояние дополнительного источника в общую freshness-витрину."""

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
        """Вернуть закреплённые в stg.pools идентификаторы по внешним pool id."""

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
        """Вернуть joined-набор snapshot'ов и справочников для enriched-слоя."""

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

    def get_latest_enriched_snapshots(self) -> list[EnrichedYieldSnapshotRecord]:
        """Вернуть последнее enriched-состояние каждого пула."""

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
        """Пересобрать витрину текущего состояния для табличных дашбордов Superset."""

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
        """Пересобрать агрегаты по протоколам и сетям для BI-сравнения."""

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
        """Пересобрать дневную rollup-витрину для стабильных BI-запросов по времени."""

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
        """Обновить витрину свежести данных для эксплуатационного контроля."""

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
