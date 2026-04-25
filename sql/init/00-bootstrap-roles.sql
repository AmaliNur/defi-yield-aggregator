DO $$
BEGIN
    IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'analytics') THEN
        CREATE ROLE analytics LOGIN PASSWORD 'analytics';
    END IF;

    IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'dagster') THEN
        CREATE ROLE dagster LOGIN PASSWORD 'dagster';
    END IF;

    IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'superset') THEN
        CREATE ROLE superset LOGIN PASSWORD 'superset';
    END IF;

    IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'superset_read') THEN
        CREATE ROLE superset_read LOGIN PASSWORD 'superset_read';
    END IF;
END
$$;
