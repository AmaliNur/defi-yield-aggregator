"""Модели для дополнительных источников контекста."""

from __future__ import annotations

from datetime import datetime
from typing import Any

from pydantic import BaseModel, Field


class SourceContextRecord(BaseModel):
    """Короткий результат опроса внешнего источника для monitoring/mart-слоя."""

    source_name: str
    endpoint_name: str
    extracted_at: datetime
    status: str
    record_count: int = 0
    details: dict[str, Any] = Field(default_factory=dict)
