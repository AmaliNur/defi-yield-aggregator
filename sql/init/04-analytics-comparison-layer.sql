\connect analytics

CREATE TABLE IF NOT EXISTS mart.protocol_yield_daily (
    snapshot_date DATE NOT NULL,
    protocol_slug TEXT NOT NULL,
    chain_slug TEXT NOT NULL,
    pool_count INTEGER NOT NULL,
    stablecoin_pool_count INTEGER NOT NULL,
    avg_tvl_usd NUMERIC(20, 4),
    avg_apy_total NUMERIC(12, 6),
    avg_apy_total_capped NUMERIC(12, 6),
    median_apy_total NUMERIC(12, 6),
    max_apy_total NUMERIC(12, 6),
    min_apy_total NUMERIC(12, 6),
    avg_quality_score NUMERIC(12, 2),
    high_risk_pool_count INTEGER NOT NULL,
    low_risk_pool_count INTEGER NOT NULL,
    last_snapshot_ts TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (snapshot_date, protocol_slug, chain_slug)
);

CREATE INDEX IF NOT EXISTS idx_protocol_yield_daily_date
    ON mart.protocol_yield_daily (snapshot_date DESC, protocol_slug, chain_slug);

ALTER TABLE mart.protocol_yield_daily
    ADD COLUMN IF NOT EXISTS avg_apy_total_capped NUMERIC(12, 6);

ALTER TABLE mart.protocol_yield_daily
    ADD COLUMN IF NOT EXISTS median_apy_total NUMERIC(12, 6);

CREATE TABLE IF NOT EXISTS mart.pool_opportunities_latest (
    pool_id TEXT PRIMARY KEY,
    snapshot_ts TIMESTAMPTZ NOT NULL,
    protocol_slug TEXT NOT NULL,
    chain_slug TEXT NOT NULL,
    symbol TEXT,
    pool_type TEXT,
    stablecoin BOOLEAN,
    tvl_usd NUMERIC(20, 4),
    apy_total NUMERIC(12, 6),
    apy_base NUMERIC(12, 6),
    apy_reward NUMERIC(12, 6),
    apy_avg_7d NUMERIC(12, 6),
    apy_delta_prev NUMERIC(12, 6),
    apy_volatility_7d NUMERIC(12, 6),
    quality_status TEXT NOT NULL,
    quality_score INTEGER NOT NULL,
    risk_level TEXT NOT NULL,
    opportunity_score NUMERIC(12, 2) NOT NULL,
    opportunity_bucket TEXT NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_pool_opportunities_latest_score
    ON mart.pool_opportunities_latest (opportunity_score DESC, opportunity_bucket, risk_level);

ALTER TABLE mart.protocol_yield_daily OWNER TO analytics;
ALTER TABLE mart.pool_opportunities_latest OWNER TO analytics;
