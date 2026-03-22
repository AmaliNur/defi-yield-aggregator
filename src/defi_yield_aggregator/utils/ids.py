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

    Для повторных загрузок важно, чтобы ключ зависел только от действительно
    стабильного внешнего идентификатора. Описательные поля вроде protocol,
    chain или symbol могут со временем меняться у источника и не должны
    порождать новый pool_id для уже известного source_pool_id.
    """

    base = "|".join(
        [
            slugify(source_name),
            slugify(source_pool_id),
        ]
    )
    digest = hashlib.sha256(base.encode("utf-8")).hexdigest()[:16]
    return f"pool_{digest}"
