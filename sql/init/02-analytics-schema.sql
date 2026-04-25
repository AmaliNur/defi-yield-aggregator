\connect analytics

CREATE SCHEMA IF NOT EXISTS raw AUTHORIZATION analytics;
CREATE SCHEMA IF NOT EXISTS stg AUTHORIZATION analytics;
CREATE SCHEMA IF NOT EXISTS mart AUTHORIZATION analytics;

SET search_path TO raw, stg, mart, public;

CREATE TABLE IF NOT EXISTS raw.defillama_pool_payloads (
    raw_id BIGSERIAL PRIMARY KEY,
    run_id TEXT NOT NULL,
    source_name TEXT NOT NULL,
    endpoint_name TEXT NOT NULL,
    extracted_at TIMESTAMPTZ NOT NULL,
    payload_hash TEXT NOT NULL,
    payload_json JSONB NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_defillama_pool_payloads_extracted_at
    ON raw.defillama_pool_payloads (extracted_at DESC);

CREATE UNIQUE INDEX IF NOT EXISTS idx_defillama_pool_payloads_source_endpoint_hash
    ON raw.defillama_pool_payloads (source_name, endpoint_name, payload_hash);

CREATE TABLE IF NOT EXISTS stg.protocols (
    protocol_slug TEXT PRIMARY KEY,
    protocol_name TEXT NOT NULL,
    category TEXT,
    updated_at TIMESTAMPTZ NOT NULL
);

CREATE TABLE IF NOT EXISTS stg.chains (
    chain_slug TEXT PRIMARY KEY,
    chain_name TEXT NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL
);

CREATE TABLE IF NOT EXISTS stg.pools (
    pool_id TEXT PRIMARY KEY,
    source_name TEXT NOT NULL,
    source_pool_id TEXT NOT NULL,
    protocol_slug TEXT NOT NULL REFERENCES stg.protocols (protocol_slug),
    chain_slug TEXT NOT NULL REFERENCES stg.chains (chain_slug),
    symbol TEXT,
    pool_type TEXT,
    underlying_tokens JSONB NOT NULL DEFAULT '[]'::JSONB,
    reward_tokens JSONB NOT NULL DEFAULT '[]'::JSONB,
    stablecoin BOOLEAN,
    exposure TEXT,
    updated_at TIMESTAMPTZ NOT NULL,
    UNIQUE (source_name, source_pool_id)
);

CREATE INDEX IF NOT EXISTS idx_pools_protocol_chain
    ON stg.pools (protocol_slug, chain_slug);

CREATE TABLE IF NOT EXISTS stg.yield_snapshots (
    snapshot_ts TIMESTAMPTZ NOT NULL,
    pool_id TEXT NOT NULL REFERENCES stg.pools (pool_id),
    tvl_usd NUMERIC(20, 4),
    apy_base NUMERIC(12, 6),
    apy_reward NUMERIC(12, 6),
    apy_total NUMERIC(12, 6),
    source_name TEXT NOT NULL,
    extracted_at TIMESTAMPTZ NOT NULL,
    quality_status TEXT NOT NULL,
    PRIMARY KEY (snapshot_ts, pool_id)
);

CREATE INDEX IF NOT EXISTS idx_yield_snapshots_pool_snapshot_ts
    ON stg.yield_snapshots (pool_id, snapshot_ts DESC);

CREATE INDEX IF NOT EXISTS idx_yield_snapshots_snapshot_ts
    ON stg.yield_snapshots (snapshot_ts DESC);

CREATE TABLE IF NOT EXISTS mart.pool_latest (
    pool_id TEXT PRIMARY KEY,
    snapshot_ts TIMESTAMPTZ NOT NULL,
    protocol_slug TEXT NOT NULL,
    chain_slug TEXT NOT NULL,
    symbol TEXT,
    pool_type TEXT,
    stablecoin BOOLEAN,
    tvl_usd NUMERIC(20, 4),
    apy_base NUMERIC(12, 6),
    apy_reward NUMERIC(12, 6),
    apy_total NUMERIC(12, 6),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_pool_latest_protocol_chain
    ON mart.pool_latest (protocol_slug, chain_slug);

CREATE TABLE IF NOT EXISTS mart.pool_yield_daily (
    snapshot_date DATE NOT NULL,
    pool_id TEXT NOT NULL,
    protocol_slug TEXT NOT NULL,
    chain_slug TEXT NOT NULL,
    avg_tvl_usd NUMERIC(20, 4),
    avg_apy_base NUMERIC(12, 6),
    avg_apy_reward NUMERIC(12, 6),
    avg_apy_total NUMERIC(12, 6),
    last_snapshot_ts TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (snapshot_date, pool_id)
);

CREATE INDEX IF NOT EXISTS idx_pool_yield_daily_date
    ON mart.pool_yield_daily (snapshot_date DESC);

CREATE TABLE IF NOT EXISTS mart.data_freshness (
    source_name TEXT PRIMARY KEY,
    status TEXT NOT NULL,
    extracted_at TIMESTAMPTZ NOT NULL,
    record_count INTEGER NOT NULL,
    lag_minutes INTEGER NOT NULL,
    details JSONB NOT NULL DEFAULT '{}'::JSONB,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

ALTER TABLE raw.defillama_pool_payloads OWNER TO analytics;
ALTER TABLE stg.protocols OWNER TO analytics;
ALTER TABLE stg.chains OWNER TO analytics;
ALTER TABLE stg.pools OWNER TO analytics;
ALTER TABLE stg.yield_snapshots OWNER TO analytics;
ALTER TABLE mart.pool_latest OWNER TO analytics;
ALTER TABLE mart.pool_yield_daily OWNER TO analytics;
ALTER TABLE mart.data_freshness OWNER TO analytics;
