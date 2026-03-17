"""Вспомогательные функции для построения канонических идентификаторов."""

from __future__ import annotations

import hashlib

from defi_yield_aggregator.utils.strings import slugify


def make_canonical_pool_id(
    *,
    source_name: str,
    source_pool_id: str,
    protocol_name: str,
    chain_name: str,
    symbol: str | None,
) -> str:
    """Построить детерминированный идентификатор пула для аналитического слоя.

    В идентификатор намеренно включается человекочитаемая логика формирования
    и короткий hash-суффикс. Это делает ключ стабильным для join-операций и
    одновременно удобным для отладки.
    """

    base = "|".join(
        [
            slugify(source_name),
            slugify(source_pool_id),
            slugify(protocol_name),
            slugify(chain_name),
            slugify(symbol or "unknown"),
        ]
    )
    digest = hashlib.sha256(base.encode("utf-8")).hexdigest()[:16]
    return f"pool_{digest}"
