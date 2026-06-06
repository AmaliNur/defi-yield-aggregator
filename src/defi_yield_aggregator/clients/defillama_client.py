"""Клиент DeFiLlama."""

from __future__ import annotations

import hashlib
from datetime import UTC, datetime
from uuid import uuid4

import httpx

from defi_yield_aggregator import __version__
from defi_yield_aggregator.models.defillama import DefiLlamaPoolRecord, ExtractBatch
from defi_yield_aggregator.settings import Settings

USER_AGENT = f"defi-yield-aggregator/{__version__}"


class DefiLlamaClient:
    """Загружает пулы DeFiLlama."""

    def __init__(self, settings: Settings) -> None:
        self._settings = settings
        self._client = httpx.Client(
            base_url=settings.defillama_base_url,
            timeout=settings.http_timeout_seconds,
            headers={"User-Agent": USER_AGENT},
        )

    def fetch_pools(self) -> ExtractBatch:
        """Получить актуальный список пулов из DeFiLlama."""

        endpoint_name = "pools"
        response = self._client.get(self._settings.defillama_pools_path)
        response.raise_for_status()
        payload = response.json()

        records = [DefiLlamaPoolRecord.model_validate(item) for item in payload.get("data", [])]
        extracted_at = datetime.now(UTC)
        run_id = f"defillama-{uuid4()}"

        return ExtractBatch(
            run_id=run_id,
            source_name="defillama",
            endpoint_name=endpoint_name,
            extracted_at=extracted_at,
            records=records,
            raw_payload={
                "status": payload.get("status", "unknown"),
                "record_count": len(records),
                "payload_hash": hashlib.sha256(response.content).hexdigest(),
                "data": payload.get("data", []),
            },
        )
