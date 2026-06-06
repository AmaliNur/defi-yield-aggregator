\connect analytics

GRANT CONNECT ON DATABASE analytics TO superset_read;

GRANT USAGE ON SCHEMA stg TO superset_read;
GRANT USAGE ON SCHEMA int TO superset_read;
GRANT USAGE ON SCHEMA mart TO superset_read;

GRANT SELECT ON ALL TABLES IN SCHEMA stg TO superset_read;
GRANT SELECT ON ALL TABLES IN SCHEMA int TO superset_read;
GRANT SELECT ON TABLE
    mart.pool_latest,
    mart.pool_yield_daily,
    mart.protocol_yield_daily,
    mart.pool_health_signals,
    mart.pool_opportunities_latest
TO superset_read;

REVOKE SELECT ON TABLE mart.data_freshness FROM superset_read;

ALTER DEFAULT PRIVILEGES FOR ROLE analytics IN SCHEMA stg
    GRANT SELECT ON TABLES TO superset_read;

ALTER DEFAULT PRIVILEGES FOR ROLE analytics IN SCHEMA int
    GRANT SELECT ON TABLES TO superset_read;

ALTER DEFAULT PRIVILEGES FOR ROLE analytics IN SCHEMA mart
    REVOKE SELECT ON TABLES FROM superset_read;
