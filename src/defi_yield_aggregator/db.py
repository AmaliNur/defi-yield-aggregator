"""Вспомогательные функции для работы с базой данных.

В проекте используется SQLAlchemy Core как основной интеграционный слой.
Такой подход даёт надёжный пул соединений, явные транзакционные границы
и при этом оставляет SQL-логику прозрачной и контролируемой.
"""

from __future__ import annotations

from functools import lru_cache

from sqlalchemy import create_engine
from sqlalchemy.engine import Engine

from defi_yield_aggregator.settings import get_settings


@lru_cache(maxsize=1)
def get_engine() -> Engine:
    """Создать и закэшировать engine аналитического хранилища."""

    settings = get_settings()
    return create_engine(
        settings.analytics_db_url,
        future=True,
        pool_pre_ping=True,
        pool_size=5,
        max_overflow=10,
    )
