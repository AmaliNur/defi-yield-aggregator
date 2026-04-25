SELECT 'pool_opportunity_buckets' AS report_section;
SELECT opportunity_bucket, COUNT(*) AS bucket_count
FROM mart.pool_opportunities_latest
GROUP BY opportunity_bucket
ORDER BY bucket_count DESC, opportunity_bucket;

SELECT 'source_freshness' AS report_section;
SELECT
    source_name,
    status,
    record_count,
    lag_minutes,
    details
FROM mart.data_freshness
ORDER BY source_name;

SELECT 'top_opportunities' AS report_section;
SELECT
    protocol_slug,
    chain_slug,
    symbol,
    opportunity_score,
    opportunity_bucket,
    risk_level,
    apy_total,
    tvl_usd
FROM mart.pool_opportunities_latest
ORDER BY opportunity_score DESC, apy_total DESC NULLS LAST
LIMIT 10;

SELECT 'protocol_daily_sample' AS report_section;
SELECT
    snapshot_date,
    protocol_slug,
    chain_slug,
    pool_count,
    avg_apy_total,
    avg_apy_total_capped,
    median_apy_total,
    avg_quality_score,
    high_risk_pool_count
FROM mart.protocol_yield_daily
ORDER BY avg_apy_total_capped DESC NULLS LAST
LIMIT 10;
