"""Идентификаторы для аналитики."""

from __future__ import annotations

import hashlib


def make_canonical_pool_id(
    *,
    source_name: str,
    source_pool_id: str,
    protocol_name: str,
    chain_name: str,
    symbol: str | None,
) -> str:
    """Построить стабильный pool_id по источнику и внешнему id."""

    base = "|".join(
        [
            source_name.strip().lower(),
            source_pool_id.strip(),
        ]
    )
    digest = hashlib.sha256(base.encode("utf-8")).hexdigest()[:16]
    return f"pool_{digest}"
