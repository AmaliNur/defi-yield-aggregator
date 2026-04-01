"""Минимальная конфигурация Apache Superset для локального аналитического стенда."""

from __future__ import annotations

import os

SQLALCHEMY_DATABASE_URI = os.environ["SUPERSET_DB_URI"]
SECRET_KEY = os.environ["SUPERSET_SECRET_KEY"]
WTF_CSRF_ENABLED = True
ROW_LIMIT = 5000
FEATURE_FLAGS = {
    "ALERT_REPORTS": False,
    "DASHBOARD_NATIVE_FILTERS": True,
    "DASHBOARD_CROSS_FILTERS": True,
}

APP_NAME = "DeFi Yield Aggregator"

# Для стартовой версии проекта достаточно простого in-process кэша.
CACHE_CONFIG = {
    "CACHE_TYPE": "SimpleCache",
    "CACHE_DEFAULT_TIMEOUT": 300,
}
DATA_CACHE_CONFIG = CACHE_CONFIG
