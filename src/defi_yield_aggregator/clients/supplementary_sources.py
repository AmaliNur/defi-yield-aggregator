"""Clients for supplementary context sources: The Graph and on-chain RPC."""

from __future__ import annotations

from datetime import UTC, datetime
from typing import Any, NamedTuple

import httpx

from defi_yield_aggregator.models.sources import SourceContextRecord
from defi_yield_aggregator.settings import Settings

USER_AGENT = "defi-yield-aggregator/0.1.0"


class TheGraphEndpoint(NamedTuple):
    url: str
    mode: str


class TheGraphClient:
    """Small GraphQL client for a configured The Graph subgraph."""

    def __init__(self, settings: Settings) -> None:
        self._settings = settings

    def fetch_subgraph_meta(self) -> SourceContextRecord:
        """Fetch subgraph metadata and a tiny protocol context query."""

        extracted_at = datetime.now(UTC)
        endpoint = self._resolve_endpoint()
        query = _clean(self._settings.thegraph_health_query)
        if endpoint is None:
            return SourceContextRecord(
                source_name="thegraph",
                endpoint_name="subgraph_meta",
                extracted_at=extracted_at,
                status="warning_not_configured",
                details={
                    "reason": (
                        "Set THEGRAPH_GRAPHQL_URL or "
                        "THEGRAPH_API_KEY + THEGRAPH_SUBGRAPH_ID"
                    ),
                    "default_subgraph_id": _clean(self._settings.thegraph_subgraph_id),
                    "api_key_configured": bool(_clean_api_key(self._settings.thegraph_api_key)),
                },
            )
        if query is None:
            return SourceContextRecord(
                source_name="thegraph",
                endpoint_name="subgraph_meta",
                extracted_at=extracted_at,
                status="warning_not_configured",
                details={"reason": "Set THEGRAPH_HEALTH_QUERY"},
            )

        try:
            response = httpx.post(
                endpoint.url,
                json={"query": query},
                headers={"User-Agent": USER_AGENT},
                timeout=self._settings.http_timeout_seconds,
            )
            response.raise_for_status()
            payload = response.json()
        except (httpx.HTTPError, ValueError) as exc:
            return SourceContextRecord(
                source_name="thegraph",
                endpoint_name="subgraph_meta",
                extracted_at=extracted_at,
                status="warning_error",
                details={
                    "error": str(exc),
                    "endpoint_mode": endpoint.mode,
                    "subgraph_id": _clean(self._settings.thegraph_subgraph_id),
                },
            )

        errors = payload.get("errors") or []
        data = payload.get("data") if isinstance(payload, dict) else None
        data = data if isinstance(data, dict) else {}
        if errors:
            return SourceContextRecord(
                source_name="thegraph",
                endpoint_name="subgraph_meta",
                extracted_at=extracted_at,
                status="warning_error",
                details={
                    "errors": errors[:3],
                    "endpoint_mode": endpoint.mode,
                    "subgraph_id": _clean(self._settings.thegraph_subgraph_id),
                    "hint": _thegraph_error_hint(errors),
                },
            )

        details = self._extract_details(data)
        details.update(
            {
                "endpoint_mode": endpoint.mode,
                "subgraph_id": _clean(self._settings.thegraph_subgraph_id),
                "api_key_configured": bool(_clean_api_key(self._settings.thegraph_api_key)),
            }
        )
        has_data = bool(data and any(value for value in data.values()))
        return SourceContextRecord(
            source_name="thegraph",
            endpoint_name="subgraph_meta",
            extracted_at=extracted_at,
            status="ok" if has_data else "warning_empty",
            record_count=1 if has_data else 0,
            details=details,
        )

    def _resolve_endpoint(self) -> TheGraphEndpoint | None:
        explicit_url = _clean(self._settings.thegraph_graphql_url)
        if explicit_url is not None:
            return TheGraphEndpoint(url=explicit_url, mode="explicit_url")

        api_key = _clean_api_key(self._settings.thegraph_api_key)
        subgraph_id = _clean(self._settings.thegraph_subgraph_id)
        if api_key is None or subgraph_id is None:
            return None

        gateway = self._settings.thegraph_gateway_url.rstrip("/")
        return TheGraphEndpoint(
            url=f"{gateway}/{api_key}/subgraphs/id/{subgraph_id}",
            mode="gateway_subgraph_id",
        )

    @staticmethod
    def _extract_details(data: dict[str, Any]) -> dict[str, Any]:
        meta_value = data.get("_meta")
        meta: dict[str, Any] = meta_value if isinstance(meta_value, dict) else {}
        block_value = meta.get("block")
        block: dict[str, Any] = block_value if isinstance(block_value, dict) else {}
        factory_value = data.get("factory")
        factory: dict[str, Any] = factory_value if isinstance(factory_value, dict) else {}
        factories_value = data.get("factories")
        factories = factories_value if isinstance(factories_value, list) else []
        if not factory and factories:
            first_factory = factories[0]
            if isinstance(first_factory, dict):
                factory = first_factory

        details: dict[str, Any] = {
            "deployment": meta.get("deployment"),
            "block_number": block.get("number"),
            "block_hash": block.get("hash"),
            "block_timestamp": block.get("timestamp"),
            "returned_fields": sorted(data.keys()),
        }

        if factory:
            details.update(
                {
                    "protocol_name": "Uniswap V3",
                    "factory_id": factory.get("id"),
                    "factory_pool_count": factory.get("poolCount"),
                    "factory_tx_count": factory.get("txCount"),
                    "factory_total_volume_usd": factory.get("totalVolumeUSD"),
                    "factory_total_value_locked_usd": factory.get("totalValueLockedUSD"),
                }
            )
        return details


class EthereumRpcClient:
    """Small JSON-RPC client for the current Ethereum chain head."""

    def __init__(self, settings: Settings) -> None:
        self._settings = settings

    def fetch_chain_head(self) -> SourceContextRecord:
        """Fetch the current block number through JSON-RPC."""

        extracted_at = datetime.now(UTC)
        endpoint_url = _clean(self._settings.rpc_ethereum_url)
        if endpoint_url is None:
            return SourceContextRecord(
                source_name="ethereum_rpc",
                endpoint_name="eth_blockNumber",
                extracted_at=extracted_at,
                status="warning_not_configured",
                details={"reason": "Set RPC_ETHEREUM_URL"},
            )

        try:
            response = httpx.post(
                endpoint_url,
                json={
                    "jsonrpc": "2.0",
                    "id": 1,
                    "method": "eth_blockNumber",
                    "params": [],
                },
                headers={"User-Agent": USER_AGENT},
                timeout=self._settings.http_timeout_seconds,
            )
            response.raise_for_status()
            payload: dict[str, Any] = response.json()
        except (httpx.HTTPError, ValueError) as exc:
            return SourceContextRecord(
                source_name="ethereum_rpc",
                endpoint_name="eth_blockNumber",
                extracted_at=extracted_at,
                status="warning_error",
                details={"error": str(exc), "chain_name": self._settings.rpc_chain_name},
            )

        if "error" in payload:
            return SourceContextRecord(
                source_name="ethereum_rpc",
                endpoint_name="eth_blockNumber",
                extracted_at=extracted_at,
                status="warning_error",
                details={"error": payload["error"], "chain_name": self._settings.rpc_chain_name},
            )

        block_number = parse_rpc_quantity(payload.get("result"))
        return SourceContextRecord(
            source_name="ethereum_rpc",
            endpoint_name="eth_blockNumber",
            extracted_at=extracted_at,
            status="ok" if block_number is not None else "warning_empty",
            record_count=1 if block_number is not None else 0,
            details={
                "chain_name": self._settings.rpc_chain_name,
                "block_number": block_number,
            },
        )


def parse_rpc_quantity(value: object) -> int | None:
    """Convert an Ethereum JSON-RPC hex quantity into an int."""

    if not isinstance(value, str) or not value.startswith("0x"):
        return None
    try:
        return int(value, 16)
    except ValueError:
        return None


def _clean(value: str | None) -> str | None:
    if value is None:
        return None
    stripped = value.strip()
    if len(stripped) >= 2 and stripped[0] == stripped[-1] and stripped[0] in {"'", '"'}:
        stripped = stripped[1:-1].strip()
    return stripped or None


def _clean_api_key(value: str | None) -> str | None:
    cleaned = _clean(value)
    if cleaned is None:
        return None
    if cleaned.lower().startswith("bearer "):
        cleaned = cleaned.split(maxsplit=1)[1].strip()
    return cleaned or None


def _thegraph_error_hint(errors: list[object]) -> str | None:
    messages = [
        error.get("message", "")
        for error in errors
        if isinstance(error, dict) and isinstance(error.get("message"), str)
    ]
    combined = " ".join(messages).lower()
    if "malformed api key" in combined:
        return (
            "The Graph gateway rejected the key format. Use a Subgraph Studio API key "
            "for subgraph queries, not a Token API/server key."
        )
    if "api key not found" in combined:
        return "The key format looks valid, but The Graph could not find this API key."
    return None
