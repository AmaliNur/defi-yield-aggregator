"""Работа со строками."""

from __future__ import annotations

import re
import unicodedata

_NON_ALNUM_RE = re.compile(r"[^a-z0-9]+")


def slugify(value: str) -> str:
    """Сделать из строки короткий slug."""

    normalized = unicodedata.normalize("NFKD", value).encode("ascii", "ignore").decode("ascii")
    normalized = normalized.strip().lower()
    slug = _NON_ALNUM_RE.sub("-", normalized).strip("-")
    return slug or "unknown"
