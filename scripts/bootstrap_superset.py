"""Инициализация Apache Superset: подключение к БД, datasets, charts и dashboard.

Запуск:
    python bootstrap_superset.py

Переменные окружения со значениями по умолчанию:
    SUPERSET_URL              http://superset:8088
    SUPERSET_ADMIN_USERNAME   admin
    SUPERSET_ADMIN_PASSWORD   admin
    SUPERSET_DB_URI           postgresql+psycopg2://superset:superset@postgres:5432/superset
    SUPERSET_ANALYTICS_DB_URI postgresql+psycopg2://superset_read:superset_read@postgres:5432/analytics
"""

from __future__ import annotations

import json
import logging
import os
import sys
import time

import requests
from sqlalchemy import create_engine, text

logging.basicConfig(level=logging.INFO, format="%(levelname)s  %(message)s")
log = logging.getLogger(__name__)

SUPERSET_URL = os.getenv("SUPERSET_URL", "http://superset:8088").rstrip("/")
USERNAME = os.getenv("SUPERSET_ADMIN_USERNAME", "admin")
PASSWORD = os.getenv("SUPERSET_ADMIN_PASSWORD", "admin")

DATABASE_NAME = "DeFi Analytics"
ANALYTICS_URI = os.getenv(
    "SUPERSET_ANALYTICS_DB_URI",
    "postgresql+psycopg2://superset_read:superset_read@postgres:5432/analytics",
)
DASHBOARD_TITLE = "DeFi Yield Aggregator"
SUPERSET_DB_URI = os.getenv(
    "SUPERSET_DB_URI",
    "postgresql+psycopg2://superset:superset@postgres:5432/superset",
)

DATASETS = [
    ("Pool Latest", "mart", "pool_latest"),
    ("Pool Yield Daily", "mart", "pool_yield_daily"),
    ("Protocol Yield Daily", "mart", "protocol_yield_daily"),
    ("Pool Health Signals", "mart", "pool_health_signals"),
    ("Pool Opportunities", "mart", "pool_opportunities_latest"),
    ("Data Freshness", "mart", "data_freshness"),
]

# Имена графиков, созданных bootstrap-скриптом; используются при очистке.
CHART_NAMES = [
    "Total Pools Monitored",
    "Total TVL (USD)",
    "Average APY by Chain",
    "Daily Average APY Trend",
    "Protocol Comparison",
    "Protocol APY Over Time",
    "Pool Count by Protocol",
    "Health Signal Distribution",
    "Risk Level by Protocol",
    "Quality Score Distribution",
    "Top Opportunities",
    "Opportunity Buckets",
    "ETL Data Freshness",
]


# ---------------------------------------------------------------------------
# Клиент
# ---------------------------------------------------------------------------


class SupersetClient:
    """Тонкая обертка над Superset REST API v1."""

    def __init__(self, base_url: str, username: str, password: str) -> None:
        self.base_url = base_url
        self.session = requests.Session()
        self._login(username, password)

    def _login(self, username: str, password: str) -> None:
        resp = self.session.post(
            f"{self.base_url}/api/v1/security/login",
            json={"username": username, "password": password, "provider": "db"},
        )
        resp.raise_for_status()
        token = resp.json()["access_token"]
        self.session.headers.update({"Authorization": f"Bearer {token}"})
        self._refresh_csrf()

    def _refresh_csrf(self) -> None:
        resp = self.session.get(f"{self.base_url}/api/v1/security/csrf_token/")
        resp.raise_for_status()
        csrf = resp.json()["result"]
        self.session.headers.update({"X-CSRFToken": csrf, "Referer": self.base_url})

    def _get(self, path: str, **kw) -> requests.Response:
        return self.session.get(f"{self.base_url}{path}", **kw)

    def _post(self, path: str, **kw) -> requests.Response:
        return self.session.post(f"{self.base_url}{path}", **kw)

    def _delete(self, path: str) -> requests.Response:
        return self.session.delete(f"{self.base_url}{path}")

    # -- очистка ------------------------------------------------------------

    def cleanup(self) -> None:
        """Удаляет все charts и dashboards, созданные bootstrap-скриптом."""
        # Сначала удаляем dashboards, потому что они ссылаются на charts.
        for d in self._get("/api/v1/dashboard/", params={"page_size": 100}).json().get("result", []):
            if d.get("dashboard_title") == DASHBOARD_TITLE:
                self._delete(f"/api/v1/dashboard/{d['id']}")
                log.info("Deleted dashboard id=%d", d["id"])

        for c in self._get("/api/v1/chart/", params={"page_size": 200}).json().get("result", []):
            if c.get("slice_name") in CHART_NAMES:
                self._delete(f"/api/v1/chart/{c['id']}")
                log.info("Deleted chart id=%d '%s'", c["id"], c["slice_name"])

    # -- база данных --------------------------------------------------------

    def ensure_database(self) -> int:
        resp = self._get("/api/v1/database/", params={"page_size": 100})
        resp.raise_for_status()
        for r in resp.json().get("result", []):
            if r["database_name"] == DATABASE_NAME:
                log.info("Database '%s' exists (id=%d)", DATABASE_NAME, r["id"])
                return r["id"]

        resp = self._post("/api/v1/database/", json={
            "database_name": DATABASE_NAME,
            "sqlalchemy_uri": ANALYTICS_URI,
            "expose_in_sqllab": True,
            "allow_run_async": True,
            "extra": '{"allows_virtual_table_explore": true}',
        })
        resp.raise_for_status()
        db_id = resp.json()["id"]
        log.info("Created database '%s' (id=%d)", DATABASE_NAME, db_id)
        return db_id

    # -- датасеты -----------------------------------------------------------

    def ensure_dataset(self, db_id: int, schema: str, table: str) -> int:
        resp = self._get("/api/v1/dataset/", params={"page_size": 200})
        resp.raise_for_status()
        for ds in resp.json().get("result", []):
            if ds.get("table_name") == table and ds.get("schema") == schema:
                log.info("Dataset '%s.%s' exists (id=%d)", schema, table, ds["id"])
                return ds["id"]

        resp = self._post("/api/v1/dataset/", json={
            "database": db_id,
            "schema": schema,
            "table_name": table,
        })
        resp.raise_for_status()
        ds_id = resp.json()["id"]
        log.info("Created dataset '%s.%s' (id=%d)", schema, table, ds_id)
        return ds_id

    # -- графики ------------------------------------------------------------

    def create_chart(self, ds_id: int, name: str, viz_type: str, params: dict) -> int:
        # Superset 4.x требует ссылку на datasource внутри params.
        params["datasource"] = f"{ds_id}__table"
        params["viz_type"] = viz_type

        resp = self._post("/api/v1/chart/", json={
            "slice_name": name,
            "viz_type": viz_type,
            "datasource_id": ds_id,
            "datasource_type": "table",
            "params": json.dumps(params),
        })
        resp.raise_for_status()
        chart_id = resp.json()["id"]
        log.info("Created chart '%s' (id=%d)", name, chart_id)
        return chart_id

    # -- дашборд ------------------------------------------------------------

    def create_dashboard(self, title: str, chart_ids: list[int]) -> int:
        position = {
            "DASHBOARD_VERSION_KEY": "v2",
            "ROOT_ID": {"type": "ROOT", "id": "ROOT_ID", "children": ["GRID_ID"]},
            "GRID_ID": {"type": "GRID", "id": "GRID_ID", "children": ["TABS-main"]},
            "HEADER_ID": {
                "type": "HEADER", "id": "HEADER_ID",
                "meta": {"text": title},
            },
            "TABS-main": {
                "type": "TABS", "id": "TABS-main",
                "children": ["TAB-1", "TAB-2", "TAB-3", "TAB-4", "TAB-5"],
            },
        }

        tabs = [
            ("TAB-1", "Yield Overview", chart_ids[0:4]),
            ("TAB-2", "Protocol Comparison", chart_ids[4:7]),
            ("TAB-3", "Risk & Quality", chart_ids[7:10]),
            ("TAB-4", "Opportunities", chart_ids[10:12]),
            ("TAB-5", "System Health", chart_ids[12:13]),
        ]

        for tab_id, tab_text, tab_charts in tabs:
            row_ids = []
            for i, cid in enumerate(tab_charts):
                row_id = f"ROW-{tab_id}-{i}"
                comp_id = f"CHART-{cid}"
                row_ids.append(row_id)
                position[row_id] = {
                    "type": "ROW", "id": row_id,
                    "children": [comp_id],
                    "meta": {"background": "BACKGROUND_TRANSPARENT"},
                }
                position[comp_id] = {
                    "type": "CHART", "id": comp_id,
                    "meta": {
                        "chartId": cid,
                        "width": 12,
                        "height": 50,
                        "sliceName": "",
                    },
                    "children": [],
                }
            position[tab_id] = {
                "type": "TAB", "id": tab_id,
                "children": row_ids,
                "meta": {"text": tab_text},
            }

        resp = self._post("/api/v1/dashboard/", json={
            "dashboard_title": title,
            "position_json": json.dumps(position),
            "published": True,
        })
        resp.raise_for_status()
        dash_id = resp.json()["id"]
        log.info("Created dashboard '%s' (id=%d)", title, dash_id)
        return dash_id


# ---------------------------------------------------------------------------
# Описания графиков
# ---------------------------------------------------------------------------


def create_all_charts(client: SupersetClient, ds: dict[str, int]) -> list[int]:
    """Создает все 13 charts и возвращает их id в порядке вкладок."""
    mk = client.create_chart
    pl = ds["pool_latest"]
    pyd = ds["pool_yield_daily"]
    prd = ds["protocol_yield_daily"]
    phs = ds["pool_health_signals"]
    po = ds["pool_opportunities_latest"]
    df = ds["data_freshness"]

    ids = []

    # ── Вкладка 1: обзор доходности ───────────────────────────────────────

    ids.append(mk(pl, "Total Pools Monitored", "big_number_total", {
        "metric": _sql("COUNT(pool_id)", "Total Pools"),
        "subheader": "pools tracked",
    }))

    ids.append(mk(pl, "Total TVL (USD)", "big_number_total", {
        "metric": _sql("SUM(tvl_usd)", "Total TVL"),
        "subheader": "total value locked",
        "y_axis_format": "$,.0f",
    }))

    ids.append(mk(pl, "Average APY by Chain", "dist_bar", {
        "metrics": [_sql("AVG(apy_total)", "Avg APY")],
        "groupby": ["chain_slug"],
        "row_limit": 25,
    }))

    ids.append(mk(pyd, "Daily Average APY Trend", "line", {
        "metrics": [_sql("AVG(avg_apy_total)", "Avg APY")],
        "granularity_sqla": "snapshot_date",
        "time_grain_sqla": "P1D",
        "time_range": "No filter",
        "groupby": [],
    }))

    # ── Вкладка 2: сравнение протоколов ───────────────────────────────────

    ids.append(mk(prd, "Protocol Comparison", "table", {
        "metrics": [
            _sql("SUM(pool_count)", "Pools"),
            _sql("AVG(avg_apy_total_capped)", "Avg APY"),
            _sql("AVG(avg_quality_score)", "Quality"),
            _sql("SUM(high_risk_pool_count)", "High Risk"),
        ],
        "groupby": ["protocol_slug", "chain_slug"],
        "row_limit": 50,
        "order_desc": True,
    }))

    ids.append(mk(prd, "Protocol APY Over Time", "line", {
        "metrics": [_sql("AVG(avg_apy_total_capped)", "Avg APY")],
        "granularity_sqla": "snapshot_date",
        "time_grain_sqla": "P1D",
        "time_range": "No filter",
        "groupby": ["protocol_slug"],
        "row_limit": 10,
    }))

    ids.append(mk(pl, "Pool Count by Protocol", "pie", {
        "metric": _sql("COUNT(pool_id)", "Pools"),
        "groupby": ["protocol_slug"],
        "row_limit": 15,
        "donut": True,
    }))

    # ── Вкладка 3: риск и качество ────────────────────────────────────────

    ids.append(mk(phs, "Health Signal Distribution", "pie", {
        "metric": _sql("COUNT(pool_id)", "Pools"),
        "groupby": ["health_signal"],
        "donut": True,
    }))

    ids.append(mk(phs, "Risk Level by Protocol", "dist_bar", {
        "metrics": [_sql("COUNT(pool_id)", "Pools")],
        "groupby": ["protocol_slug"],
        "columns": ["risk_level"],
        "row_limit": 15,
    }))

    ids.append(mk(phs, "Quality Score Distribution", "dist_bar", {
        "metrics": [_sql("COUNT(pool_id)", "Pools")],
        "groupby": ["quality_score"],
    }))

    # ── Вкладка 4: возможности ────────────────────────────────────────────

    ids.append(mk(po, "Top Opportunities", "table", {
        "metrics": [
            _sql("MAX(opportunity_score)", "Score"),
            _sql("MAX(apy_total)", "APY"),
            _sql("MAX(tvl_usd)", "TVL"),
            _sql("MAX(quality_score)", "Quality"),
        ],
        "groupby": [
            "protocol_slug", "chain_slug", "symbol",
            "opportunity_bucket", "risk_level",
        ],
        "row_limit": 25,
        "order_desc": True,
    }))

    ids.append(mk(po, "Opportunity Buckets", "pie", {
        "metric": _sql("COUNT(pool_id)", "Pools"),
        "groupby": ["opportunity_bucket"],
        "donut": True,
    }))

    # ── Вкладка 5: состояние системы ──────────────────────────────────────

    ids.append(mk(df, "ETL Data Freshness", "table", {
        "all_columns": [
            "source_name", "status", "extracted_at",
            "record_count", "lag_minutes",
        ],
        "row_limit": 50,
        "order_desc": False,
    }))

    return ids


def _sql(expr: str, label: str) -> dict:
    return {"expressionType": "SQL", "sqlExpression": expr, "label": label}


def link_slices_to_dashboard(dashboard_id: int, chart_ids: list[int]) -> None:
    """Напрямую добавляет dashboard_slices в metadata DB Superset.

    REST API создает position_json, но не заполняет таблицу связей
    dashboard_slices, поэтому dashboard UI не находит charts. Эта функция
    исправляет связь между dashboard и графиками.
    """
    engine = create_engine(SUPERSET_DB_URI)
    with engine.begin() as conn:
        conn.execute(
            text("DELETE FROM dashboard_slices WHERE dashboard_id = :did"),
            {"did": dashboard_id},
        )
        for cid in chart_ids:
            conn.execute(
                text(
                    "INSERT INTO dashboard_slices (dashboard_id, slice_id) "
                    "VALUES (:did, :sid) ON CONFLICT DO NOTHING"
                ),
                {"did": dashboard_id, "sid": cid},
            )
    log.info("Linked %d charts to dashboard %d", len(chart_ids), dashboard_id)


# ---------------------------------------------------------------------------
# Точка входа
# ---------------------------------------------------------------------------


def wait_for_superset(url: str, timeout: int = 120) -> None:
    log.info("Waiting for Superset at %s ...", url)
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            if requests.get(f"{url}/health", timeout=5).status_code == 200:
                log.info("Superset is ready")
                return
        except requests.ConnectionError:
            pass
        time.sleep(3)
    raise RuntimeError(f"Superset not ready after {timeout}s")


def main() -> None:
    wait_for_superset(SUPERSET_URL)

    client = SupersetClient(SUPERSET_URL, USERNAME, PASSWORD)
    log.info("Authenticated to Superset")

    # 0. Очистить артефакты предыдущего bootstrap-запуска.
    client.cleanup()

    # 1. Подключение к базе данных.
    db_id = client.ensure_database()

    # 2. Датасеты.
    ds_ids: dict[str, int] = {}
    for _name, schema, table in DATASETS:
        ds_ids[table] = client.ensure_dataset(db_id, schema, table)

    # 3. Графики, которые всегда создаются заново после очистки.
    chart_ids = create_all_charts(client, ds_ids)

    # 4. Дашборд.
    dash_id = client.create_dashboard(DASHBOARD_TITLE, chart_ids)

    # 5. Связать charts с dashboard, потому что REST API этого не делает.
    link_slices_to_dashboard(dash_id, chart_ids)

    log.info("Bootstrap complete! Open %s to view the dashboard.", SUPERSET_URL)


if __name__ == "__main__":
    try:
        main()
    except Exception:
        log.exception("Bootstrap failed")
        sys.exit(1)
