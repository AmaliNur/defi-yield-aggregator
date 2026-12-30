"""Автоматическая настройка Apache Superset: подключение, датасеты, графики и дашборд.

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
]

INTERNAL_DATASETS = {("mart", "data_freshness")}

# Имена графиков для очистки перед новым запуском.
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

# Разметка вкладок: каждая строка - список пар (имя графика, ширина) и высота.
# Сумма ширин в строке не превышает 12 колонок сетки Superset.
DASHBOARD_LAYOUT: list[tuple[str, list[tuple[list[tuple[str, int]], int]]]] = [
    ("Yield Overview", [
        ([("Total Pools Monitored", 6), ("Total TVL (USD)", 6)], 16),
        ([("Average APY by Chain", 7), ("Daily Average APY Trend", 5)], 54),
    ]),
    ("Protocol Comparison", [
        ([("Protocol Comparison", 7), ("Pool Count by Protocol", 5)], 60),
        ([("Protocol APY Over Time", 12)], 50),
    ]),
    ("Risk & Quality", [
        ([("Health Signal Distribution", 5), ("Quality Score Distribution", 7)], 50),
        ([("Risk Level by Protocol", 12)], 54),
    ]),
    ("Opportunities", [
        ([("Top Opportunities", 8), ("Opportunity Buckets", 4)], 70),
    ]),
]


# ---------------------------------------------------------------------------
# Клиент
# ---------------------------------------------------------------------------


class SupersetClient:
    """Клиент Superset API."""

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
        """Удалить старые графики и дашборд проекта."""
        # Сначала удаляем дашборд, потом связанные графики.
        for d in self._get("/api/v1/dashboard/", params={"page_size": 100}).json().get("result", []):
            if d.get("dashboard_title") == DASHBOARD_TITLE:
                self._delete(f"/api/v1/dashboard/{d['id']}")
                log.info("Удален дашборд id=%d", d["id"])

        for c in self._get("/api/v1/chart/", params={"page_size": 200}).json().get("result", []):
            if c.get("slice_name") in CHART_NAMES:
                self._delete(f"/api/v1/chart/{c['id']}")
                log.info("Удален график id=%d '%s'", c["id"], c["slice_name"])

        for ds in self._get("/api/v1/dataset/", params={"page_size": 500}).json().get("result", []):
            dataset_key = (ds.get("schema"), ds.get("table_name"))
            if dataset_key in INTERNAL_DATASETS:
                self._delete(f"/api/v1/dataset/{ds['id']}")
                log.info("Удален служебный датасет id=%d '%s.%s'", ds["id"], *dataset_key)

    # -- база данных --------------------------------------------------------

    def ensure_database(self) -> int:
        resp = self._get("/api/v1/database/", params={"page_size": 100})
        resp.raise_for_status()
        for r in resp.json().get("result", []):
            if r["database_name"] == DATABASE_NAME:
                log.info("База '%s' уже есть (id=%d)", DATABASE_NAME, r["id"])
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
        log.info("Создана база '%s' (id=%d)", DATABASE_NAME, db_id)
        return db_id

    # -- датасеты -----------------------------------------------------------

    def ensure_dataset(self, db_id: int, schema: str, table: str) -> int:
        resp = self._get("/api/v1/dataset/", params={"page_size": 200})
        resp.raise_for_status()
        for ds in resp.json().get("result", []):
            if ds.get("table_name") == table and ds.get("schema") == schema:
                log.info("Датасет '%s.%s' уже есть (id=%d)", schema, table, ds["id"])
                return ds["id"]

        resp = self._post("/api/v1/dataset/", json={
            "database": db_id,
            "schema": schema,
            "table_name": table,
        })
        resp.raise_for_status()
        ds_id = resp.json()["id"]
        log.info("Создан датасет '%s.%s' (id=%d)", schema, table, ds_id)
        return ds_id

    # -- графики ------------------------------------------------------------

    def create_chart(self, ds_id: int, name: str, viz_type: str, params: dict) -> int:
        # Superset 4.x требует ссылку на источник данных внутри params.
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
        log.info("Создан график '%s' (id=%d)", name, chart_id)
        return chart_id

    # -- дашборд ------------------------------------------------------------

    def create_dashboard(self, title: str, charts: dict[str, int]) -> int:
        tab_ids = [f"TAB-{index}" for index in range(1, len(DASHBOARD_LAYOUT) + 1)]
        position: dict = {
            "DASHBOARD_VERSION_KEY": "v2",
            "ROOT_ID": {"type": "ROOT", "id": "ROOT_ID", "children": ["GRID_ID"]},
            "GRID_ID": {"type": "GRID", "id": "GRID_ID", "children": ["TABS-main"]},
            "HEADER_ID": {
                "type": "HEADER", "id": "HEADER_ID",
                "meta": {"text": title},
            },
            "TABS-main": {"type": "TABS", "id": "TABS-main", "children": tab_ids},
        }

        for tab_id, (tab_text, rows) in zip(tab_ids, DASHBOARD_LAYOUT, strict=True):
            row_ids = []
            for row_index, (row_charts, height) in enumerate(rows):
                row_id = f"ROW-{tab_id}-{row_index}"
                row_ids.append(row_id)
                chart_components = []
                for chart_name, width in row_charts:
                    chart_id = charts[chart_name]
                    comp_id = f"CHART-{chart_id}"
                    chart_components.append(comp_id)
                    position[comp_id] = {
                        "type": "CHART", "id": comp_id,
                        "meta": {
                            "chartId": chart_id,
                            "width": width,
                            "height": height,
                            "sliceName": chart_name,
                        },
                        "children": [],
                    }
                position[row_id] = {
                    "type": "ROW", "id": row_id,
                    "children": chart_components,
                    "meta": {"background": "BACKGROUND_TRANSPARENT"},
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
        log.info("Создан дашборд '%s' (id=%d)", title, dash_id)
        return dash_id


# ---------------------------------------------------------------------------
# Описания графиков
# ---------------------------------------------------------------------------


def create_all_charts(client: SupersetClient, ds: dict[str, int]) -> dict[str, int]:
    """Создать все графики и вернуть соответствие имени и id."""
    pl = ds["pool_latest"]
    pyd = ds["pool_yield_daily"]
    prd = ds["protocol_yield_daily"]
    phs = ds["pool_health_signals"]
    po = ds["pool_opportunities_latest"]

    charts: dict[str, int] = {}

    def add(ds_id: int, name: str, viz_type: str, params: dict) -> None:
        charts[name] = client.create_chart(ds_id, name, viz_type, params)

    # ── Вкладка 1: обзор доходности ───────────────────────────────────────

    add(pl, "Total Pools Monitored", "big_number_total", {
        "metric": _sql("COUNT(pool_id)", "Total Pools"),
        "subheader": "pools tracked",
    })

    add(pl, "Total TVL (USD)", "big_number_total", {
        "metric": _sql("SUM(tvl_usd)", "Total TVL"),
        "subheader": "total value locked",
        "y_axis_format": "$,.0f",
    })

    add(pl, "Average APY by Chain", "dist_bar", {
        "metrics": [_capped_avg("apy_total")],
        "groupby": ["chain_slug"],
        "row_limit": 25,
    })

    add(pyd, "Daily Average APY Trend", "line", {
        "metrics": [_capped_avg("avg_apy_total")],
        "granularity_sqla": "snapshot_date",
        "time_grain_sqla": "P1D",
        "time_range": "No filter",
        "groupby": [],
    })

    # ── Вкладка 2: сравнение протоколов ───────────────────────────────────

    add(prd, "Protocol Comparison", "table", {
        "metrics": [
            _sql("SUM(pool_count)", "Pools"),
            _sql("AVG(avg_apy_total_capped)", "Avg APY"),
            _sql("AVG(avg_quality_score)", "Quality"),
            _sql("SUM(high_risk_pool_count)", "High Risk"),
        ],
        "groupby": ["protocol_slug", "chain_slug"],
        "row_limit": 50,
        "order_desc": True,
    })

    add(prd, "Protocol APY Over Time", "line", {
        "metrics": [_sql("AVG(avg_apy_total_capped)", "Avg APY")],
        "granularity_sqla": "snapshot_date",
        "time_grain_sqla": "P1D",
        "time_range": "No filter",
        "groupby": ["protocol_slug"],
        "row_limit": 10,
    })

    add(pl, "Pool Count by Protocol", "pie", {
        "metric": _sql("COUNT(pool_id)", "Pools"),
        "groupby": ["protocol_slug"],
        "row_limit": 15,
        "donut": True,
    })

    # ── Вкладка 3: риск и качество ────────────────────────────────────────

    add(phs, "Health Signal Distribution", "pie", {
        "metric": _sql("COUNT(pool_id)", "Pools"),
        "groupby": ["health_signal"],
        "donut": True,
    })

    add(phs, "Risk Level by Protocol", "dist_bar", {
        "metrics": [_sql("COUNT(pool_id)", "Pools")],
        "groupby": ["protocol_slug"],
        "columns": ["risk_level"],
        "row_limit": 15,
    })

    add(phs, "Quality Score Distribution", "dist_bar", {
        "metrics": [_sql("COUNT(pool_id)", "Pools")],
        "groupby": ["quality_score"],
    })

    # ── Вкладка 4: возможности ────────────────────────────────────────────

    add(po, "Top Opportunities", "table", {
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
    })

    add(po, "Opportunity Buckets", "pie", {
        "metric": _sql("COUNT(pool_id)", "Pools"),
        "groupby": ["opportunity_bucket"],
        "donut": True,
    })

    return charts


def _sql(expr: str, label: str) -> dict:
    return {"expressionType": "SQL", "sqlExpression": expr, "label": label}


def _capped_avg(column: str) -> dict:
    """Средняя APY с потолком 100%, как в mart.protocol_yield_daily.

    Без ограничения единичные пулы с APY в сотни тысяч процентов искажают среднее.
    """
    return _sql(f"AVG(LEAST(COALESCE({column}, 0), 100))", "Avg APY, cap 100%")


def link_slices_to_dashboard(dashboard_id: int, chart_ids: list[int]) -> None:
    """Связать дашборд с графиками в базе Superset.

    REST API создает разметку дашборда, но не всегда заполняет таблицу связей.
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
    log.info("К дашборду %d привязано графиков: %d", dashboard_id, len(chart_ids))


# ---------------------------------------------------------------------------
# Точка входа
# ---------------------------------------------------------------------------


def wait_for_superset(url: str, timeout: int = 120) -> None:
    log.info("Ждем Superset: %s ...", url)
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            if requests.get(f"{url}/health", timeout=5).status_code == 200:
                log.info("Superset готов")
                return
        except requests.ConnectionError:
            pass
        time.sleep(3)
    raise RuntimeError(f"Superset не готов после {timeout} секунд")


def main() -> None:
    wait_for_superset(SUPERSET_URL)

    client = SupersetClient(SUPERSET_URL, USERNAME, PASSWORD)
    log.info("Вход в Superset выполнен")

    # 0. Удалить старые объекты проекта.
    client.cleanup()

    # 1. Подключение к базе данных.
    db_id = client.ensure_database()

    # 2. Датасеты.
    ds_ids: dict[str, int] = {}
    for _name, schema, table in DATASETS:
        ds_ids[table] = client.ensure_dataset(db_id, schema, table)

    # 3. Создать графики заново.
    charts = create_all_charts(client, ds_ids)

    # 4. Дашборд.
    dash_id = client.create_dashboard(DASHBOARD_TITLE, charts)

    # 5. Связать графики с дашбордом.
    link_slices_to_dashboard(dash_id, list(charts.values()))

    log.info("Настройка завершена. Дашборд доступен здесь: %s", SUPERSET_URL)


if __name__ == "__main__":
    try:
        main()
    except Exception:
        log.exception("Настройка Superset не выполнена")
        sys.exit(1)
