\connect analytics

CREATE SCHEMA IF NOT EXISTS int AUTHORIZATION analytics;

CREATE TABLE IF NOT EXISTS int.yield_snapshots_enriched (
    snapshot_ts TIMESTAMPTZ NOT NULL,
    pool_id TEXT NOT NULL REFERENCES stg.pools (pool_id),
    protocol_slug TEXT NOT NULL,
    chain_slug TEXT NOT NULL,
    symbol TEXT,
    pool_type TEXT,
    stablecoin BOOLEAN,
    exposure TEXT,
    tvl_usd NUMERIC(20, 4),
    apy_base NUMERIC(12, 6),
    apy_reward NUMERIC(12, 6),
    apy_total NUMERIC(12, 6),
    source_name TEXT NOT NULL,
    extracted_at TIMESTAMPTZ NOT NULL,
    source_quality_status TEXT NOT NULL,
    quality_status TEXT NOT NULL,
    quality_score INTEGER NOT NULL,
    apy_delta_prev NUMERIC(12, 6),
    tvl_delta_prev NUMERIC(20, 4),
    apy_avg_24h NUMERIC(12, 6),
    apy_avg_7d NUMERIC(12, 6),
    tvl_avg_7d NUMERIC(20, 4),
    apy_volatility_7d NUMERIC(12, 6),
    observations_7d INTEGER NOT NULL,
    risk_level TEXT NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (snapshot_ts, pool_id)
);

CREATE INDEX IF NOT EXISTS idx_yield_snapshots_enriched_pool_snapshot_ts
    ON int.yield_snapshots_enriched (pool_id, snapshot_ts DESC);

CREATE INDEX IF NOT EXISTS idx_yield_snapshots_enriched_risk_level
    ON int.yield_snapshots_enriched (risk_level, snapshot_ts DESC);

ALTER TABLE mart.pool_latest
    ADD COLUMN IF NOT EXISTS quality_status TEXT NOT NULL DEFAULT 'ok';

ALTER TABLE mart.pool_latest
    ADD COLUMN IF NOT EXISTS quality_score INTEGER NOT NULL DEFAULT 100;

ALTER TABLE mart.pool_latest
    ADD COLUMN IF NOT EXISTS risk_level TEXT NOT NULL DEFAULT 'low';

ALTER TABLE mart.pool_yield_daily
    ADD COLUMN IF NOT EXISTS avg_quality_score NUMERIC(12, 2);

ALTER TABLE mart.pool_yield_daily
    ADD COLUMN IF NOT EXISTS max_apy_total NUMERIC(12, 6);

ALTER TABLE mart.pool_yield_daily
    ADD COLUMN IF NOT EXISTS min_apy_total NUMERIC(12, 6);

ALTER TABLE mart.pool_yield_daily
    ADD COLUMN IF NOT EXISTS observations_count INTEGER NOT NULL DEFAULT 0;

CREATE TABLE IF NOT EXISTS mart.pool_health_signals (
    pool_id TEXT PRIMARY KEY,
    snapshot_ts TIMESTAMPTZ NOT NULL,
    protocol_slug TEXT NOT NULL,
    chain_slug TEXT NOT NULL,
    symbol TEXT,
    pool_type TEXT,
    stablecoin BOOLEAN,
    tvl_usd NUMERIC(20, 4),
    apy_total NUMERIC(12, 6),
    quality_status TEXT NOT NULL,
    quality_score INTEGER NOT NULL,
    risk_level TEXT NOT NULL,
    health_signal TEXT NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_pool_health_signals_signal
    ON mart.pool_health_signals (health_signal, risk_level);

ALTER TABLE int.yield_snapshots_enriched OWNER TO analytics;
ALTER TABLE mart.pool_health_signals OWNER TO analytics;
