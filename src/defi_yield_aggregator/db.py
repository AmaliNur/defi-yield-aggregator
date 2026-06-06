"""Подключение к базе данных."""

from __future__ import annotations

from functools import lru_cache

from sqlalchemy import create_engine
from sqlalchemy.engine import Engine

from defi_yield_aggregator.settings import get_settings


@lru_cache(maxsize=1)
def get_engine() -> Engine:
    """Вернуть подключение SQLAlchemy."""

    settings = get_settings()
    return create_engine(
        settings.analytics_db_url,
        future=True,
        pool_pre_ping=True,
        pool_size=5,
        max_overflow=10,
    )
