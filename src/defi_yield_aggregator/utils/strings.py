"""Вспомогательные функции для нормализации строк."""

from __future__ import annotations

import re
import unicodedata

_NON_ALNUM_RE = re.compile(r"[^a-z0-9]+")


def slugify(value: str) -> str:
    """Преобразовать произвольную строку в стабильный slug нижнего регистра.

    Функция намеренно остаётся простой и детерминированной, поскольку именно
    такое поведение требуется для построения канонических аналитических ключей.
    """

    normalized = unicodedata.normalize("NFKD", value).encode("ascii", "ignore").decode("ascii")
    normalized = normalized.strip().lower()
    slug = _NON_ALNUM_RE.sub("-", normalized).strip("-")
    return slug or "unknown"
