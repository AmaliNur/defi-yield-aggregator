"""Сервисы записи данных и пересборки витрин аналитического хранилища.

Repository-слой инкапсулирует весь SQL, чтобы функции Dagster assets
оставались компактными, читаемыми и сфокусированными на оркестрации.
"""

from __future__ import annotations

import json
from collections.abc import Iterable
from datetime import datetime, timezone

from sqlalchemy import text
from sqlalchemy.engine import Engine

from defi_yield_aggregator.models.defillama import (
    ChainRecord,
    ExtractBatch,
    PoolRecord,
    ProtocolRecord,
    YieldSnapshotRecord,
)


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
            ) VALUES (
                :run_id,
                :source_name,
                :endpoint_name,
                :extracted_at,
                :payload_hash,
                CAST(:payload_json AS JSONB)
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

    def upsert_protocols(self, protocols: Iterable[ProtocolRecord]) -> int:
        rows = [record.model_dump() for record in protocols]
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
        rows = [record.model_dump() for record in chains]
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
        rows = [self._serialize_json_fields(record.model_dump()) for record in pools]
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
            ON CONFLICT (pool_id) DO UPDATE SET
                source_pool_id = EXCLUDED.source_pool_id,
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

    def upsert_yield_snapshots(self, snapshots: Iterable[YieldSnapshotRecord]) -> int:
        rows = [record.model_dump() for record in snapshots]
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
                updated_at
            )
            SELECT DISTINCT ON (ys.pool_id)
                ys.pool_id,
                ys.snapshot_ts,
                p.protocol_slug,
                p.chain_slug,
                p.symbol,
                p.pool_type,
                p.stablecoin,
                ys.tvl_usd,
                ys.apy_base,
                ys.apy_reward,
                ys.apy_total,
                NOW()
            FROM stg.yield_snapshots AS ys
            INNER JOIN stg.pools AS p
                ON p.pool_id = ys.pool_id
            ORDER BY ys.pool_id, ys.snapshot_ts DESC
            """
        )

        count_statement = text("SELECT COUNT(*) FROM mart.pool_latest")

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
                last_snapshot_ts
            )
            SELECT
                DATE(ys.snapshot_ts AT TIME ZONE 'UTC') AS snapshot_date,
                ys.pool_id,
                p.protocol_slug,
                p.chain_slug,
                AVG(ys.tvl_usd) AS avg_tvl_usd,
                AVG(ys.apy_base) AS avg_apy_base,
                AVG(ys.apy_reward) AS avg_apy_reward,
                AVG(ys.apy_total) AS avg_apy_total,
                MAX(ys.snapshot_ts) AS last_snapshot_ts
            FROM stg.yield_snapshots AS ys
            INNER JOIN stg.pools AS p
                ON p.pool_id = ys.pool_id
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

        current_time = datetime.now(timezone.utc)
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
