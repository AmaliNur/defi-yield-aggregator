"""Клиенты дополнительных источников доходности."""

from __future__ import annotations

import hashlib
import json
from datetime import UTC, datetime
from math import copysign, isfinite
from typing import Any
from uuid import uuid4

import httpx

from defi_yield_aggregator import __version__
from defi_yield_aggregator.models.defillama import DefiLlamaPoolRecord, ExtractBatch
from defi_yield_aggregator.settings import Settings

USER_AGENT = f"defi-yield-aggregator/{__version__}"
MAX_STORABLE_APY_PERCENT = 999_999.0

STABLE_ASSET_SYMBOLS = {
    "BOLD",
    "DAI",
    "DOLA",
    "FRAX",
    "GHO",
    "LUSD",
    "PYUSD",
    "SUSD",
    "USDC",
    "USDC.E",
    "USDE",
    "USDS",
    "USDT",
}

CHAIN_ID_NAMES = {
    1: "Ethereum",
    10: "Optimism",
    130: "Unichain",
    137: "Polygon",
    480: "World Chain",
    143: "Monad",
    4217: "Tempo",
    8453: "Base",
    42161: "Arbitrum",
    747474: "Katana",
}

MORPHO_VAULTS_QUERY = """
query DefiYieldAggregatorMorphoVaults {
  vaultV2s(first: %(first)s, where: { chainId_in: [%(chain_ids)s] }) {
    items {
      address
      symbol
      name
      listed
      totalAssetsUsd
      liquidityUsd
      avgNetApy
      avgNetApyExcludingRewards
      asset {
        address
        symbol
      }
      chain {
        id
        network
      }
      rewards {
        supplyApr
        asset {
          address
          symbol
        }
      }
    }
  }
}
""".strip()


class BeefyClient:
    """Загружает APY и TVL пулов Beefy."""

    def __init__(self, settings: Settings) -> None:
        self._settings = settings
        self._client = httpx.Client(
            base_url=settings.beefy_base_url,
            timeout=settings.http_timeout_seconds,
            headers={"User-Agent": USER_AGENT},
        )

    def fetch_vaults(self) -> ExtractBatch:
        """Вернуть пулы Beefy в общем формате проекта."""

        source_name = "beefy"
        endpoint_name = "vaults_apy_tvl"
        extracted_at = datetime.now(UTC)

        try:
            vaults_payload = self._get_json(self._settings.beefy_vaults_path)
            apy_payload = self._get_json(self._settings.beefy_apy_path)
            tvl_payload = self._get_json(self._settings.beefy_tvl_path)
        except (httpx.HTTPError, ValueError) as exc:
            return _empty_batch(
                source_name=source_name,
                endpoint_name=endpoint_name,
                extracted_at=extracted_at,
                status="warning_error",
                details={"error": str(exc)},
            )

        vaults = vaults_payload if isinstance(vaults_payload, list) else []
        apy_by_vault = apy_payload if isinstance(apy_payload, dict) else {}
        tvl_by_vault = _flatten_beefy_tvl(tvl_payload)

        records: list[DefiLlamaPoolRecord] = []
        raw_records: list[dict[str, Any]] = []
        for vault in vaults:
            if not isinstance(vault, dict):
                continue
            if not _is_live_beefy_vault(vault):
                continue

            vault_id = _clean_str(vault.get("id"))
            chain_name = _clean_str(vault.get("chain"))
            if vault_id is None or chain_name is None:
                continue

            assets = _string_list(vault.get("assets"))
            symbol = _clean_str(vault.get("token")) or _clean_str(vault.get("name")) or vault_id
            tvl_usd = _as_float(tvl_by_vault.get(vault_id))
            apy_total = _decimal_rate_to_percent(apy_by_vault.get(vault_id))

            normalized = {
                "pool": vault_id,
                "chain": chain_name,
                "project": "Beefy",
                "symbol": symbol,
                "tvlUsd": tvl_usd,
                "apy": apy_total,
                "underlyingTokens": assets,
                "rewardTokens": [],
                "stablecoin": _looks_stable_assets(assets or [symbol]),
                "exposure": _clean_str(vault.get("strategyType")) or _clean_str(vault.get("type")),
                "category": "vault",
            }
            records.append(DefiLlamaPoolRecord.model_validate(normalized))
            raw_records.append({"vault": vault, "apy": apy_by_vault.get(vault_id), "tvl": tvl_usd})

            if len(records) >= self._settings.beefy_max_vaults:
                break

        return _batch(
            source_name=source_name,
            endpoint_name=endpoint_name,
            extracted_at=extracted_at,
            status="ok" if records else "warning_empty",
            records=records,
            data=raw_records,
            details={
                "vault_endpoint": self._settings.beefy_vaults_path,
                "apy_endpoint": self._settings.beefy_apy_path,
                "tvl_endpoint": self._settings.beefy_tvl_path,
            },
        )

    def _get_json(self, path: str) -> Any:
        response = self._client.get(path)
        response.raise_for_status()
        return response.json()


class LidoClient:
    """Загружает APR stETH из публичного Lido API."""

    def __init__(self, settings: Settings) -> None:
        self._settings = settings
        self._client = httpx.Client(
            base_url=settings.lido_base_url,
            timeout=settings.http_timeout_seconds,
            headers={"User-Agent": USER_AGENT},
        )

    def fetch_steth_apr(self) -> ExtractBatch:
        """Вернуть APR stETH в общем формате проекта."""

        source_name = "lido"
        endpoint_name = "steth_apr_sma"
        extracted_at = datetime.now(UTC)

        try:
            apr_payload = self._get_json(self._settings.lido_steth_apr_sma_path)
        except (httpx.HTTPError, ValueError) as exc:
            return _empty_batch(
                source_name=source_name,
                endpoint_name=endpoint_name,
                extracted_at=extracted_at,
                status="warning_error",
                details={
                    "error": str(exc),
                    "apr_endpoint": self._settings.lido_steth_apr_sma_path,
                },
            )

        optional_details: dict[str, object] = {}
        stats_payload = self._try_get_json(
            self._settings.lido_steth_stats_path,
            optional_details,
            label="stats",
        )
        price_payload = self._try_get_json(
            self._settings.lido_steth_price_path,
            optional_details,
            label="price",
        )
        record = _lido_steth_record(apr_payload, stats_payload, price_payload)
        records = [record] if record is not None else []

        return _batch(
            source_name=source_name,
            endpoint_name=endpoint_name,
            extracted_at=extracted_at,
            status="ok" if records else "warning_empty",
            records=records,
            data=[
                {
                    "apr": apr_payload,
                    "stats": stats_payload,
                    "price": price_payload,
                }
            ],
            details={
                "apr_endpoint": self._settings.lido_steth_apr_sma_path,
                "stats_endpoint": self._settings.lido_steth_stats_path,
                "price_endpoint": self._settings.lido_steth_price_path,
                "apr_window": "7d_sma",
                **optional_details,
            },
        )

    def _get_json(self, path: str) -> Any:
        response = self._client.get(path)
        response.raise_for_status()
        return response.json()

    def _try_get_json(
        self,
        path: str,
        details: dict[str, object],
        *,
        label: str,
    ) -> Any:
        try:
            return self._get_json(path)
        except (httpx.HTTPError, ValueError) as exc:
            details[f"{label}_status"] = "warning_error"
            details[f"{label}_error"] = str(exc)
            return None


class MorphoClient:
    """Загружает доходность пулов Morpho через GraphQL."""

    def __init__(self, settings: Settings) -> None:
        self._settings = settings

    def fetch_vaults(self) -> ExtractBatch:
        """Вернуть пулы Morpho в общем формате проекта."""

        source_name = "morpho"
        endpoint_name = "vault_v2s"
        extracted_at = datetime.now(UTC)
        chain_ids = _parse_chain_ids(self._settings.morpho_chain_ids)
        query = MORPHO_VAULTS_QUERY % {
            "first": self._settings.morpho_max_vaults,
            "chain_ids": ", ".join(str(chain_id) for chain_id in chain_ids),
        }

        try:
            response = httpx.post(
                self._settings.morpho_graphql_url,
                json={"query": query},
                headers={"User-Agent": USER_AGENT},
                timeout=self._settings.http_timeout_seconds,
            )
            response.raise_for_status()
            payload = response.json()
        except (httpx.HTTPError, ValueError) as exc:
            return _empty_batch(
                source_name=source_name,
                endpoint_name=endpoint_name,
                extracted_at=extracted_at,
                status="warning_error",
                details={"error": str(exc), "graphql_url": self._settings.morpho_graphql_url},
            )

        errors = payload.get("errors") if isinstance(payload, dict) else None
        if errors:
            return _empty_batch(
                source_name=source_name,
                endpoint_name=endpoint_name,
                extracted_at=extracted_at,
                status="warning_error",
                details={
                    "errors": errors[:3] if isinstance(errors, list) else errors,
                    "graphql_url": self._settings.morpho_graphql_url,
                },
            )

        items = _graphql_items(payload, "vaultV2s")
        records: list[DefiLlamaPoolRecord] = []
        raw_records: list[dict[str, Any]] = []
        for item in items:
            if not isinstance(item, dict):
                continue
            if item.get("listed") is False:
                continue

            address = _clean_str(item.get("address"))
            chain_value = item.get("chain")
            chain: dict[str, Any] = chain_value if isinstance(chain_value, dict) else {}
            chain_id = _as_int(chain.get("id"))
            if address is None or chain_id is None:
                continue

            asset_value = item.get("asset")
            asset: dict[str, Any] = asset_value if isinstance(asset_value, dict) else {}
            asset_symbol = _clean_str(asset.get("symbol"))
            asset_address = _clean_str(asset.get("address"))
            symbol = _clean_str(item.get("symbol")) or asset_symbol or _clean_str(item.get("name"))
            if symbol is None:
                symbol = f"morpho-{address[:8]}"

            rewards_value = item.get("rewards")
            rewards: list[Any] = rewards_value if isinstance(rewards_value, list) else []
            reward_rates = [
                value
                for value in (_decimal_rate_to_percent(_reward_apr(row)) for row in rewards)
                if value is not None
            ]
            reward_apr = sum(reward_rates)
            base_apy = _decimal_rate_to_percent(item.get("avgNetApyExcludingRewards"))
            total_apy = _decimal_rate_to_percent(item.get("avgNetApy"))
            if total_apy is None and base_apy is not None:
                total_apy = round(base_apy + reward_apr, 6)

            chain_name = _clean_str(chain.get("network")) or CHAIN_ID_NAMES.get(
                chain_id,
                str(chain_id),
            )
            tvl_usd = _as_float(item.get("totalAssetsUsd")) or _as_float(
                item.get("liquidityUsd")
            )
            normalized = {
                "pool": f"{chain_id}:{address.lower()}",
                "chain": chain_name,
                "project": "Morpho",
                "symbol": symbol,
                "tvlUsd": tvl_usd,
                "apy": total_apy,
                "apyBase": base_apy,
                "apyReward": reward_apr or None,
                "underlyingTokens": [asset_address] if asset_address else [],
                "rewardTokens": _reward_tokens(rewards),
                "stablecoin": _looks_stable_assets([asset_symbol or symbol]),
                "exposure": "morpho_vault_v2",
                "category": "vault",
            }
            records.append(DefiLlamaPoolRecord.model_validate(normalized))
            raw_records.append(item)

        return _batch(
            source_name=source_name,
            endpoint_name=endpoint_name,
            extracted_at=extracted_at,
            status="ok" if records else "warning_empty",
            records=records,
            data=raw_records,
            details={
                "graphql_url": self._settings.morpho_graphql_url,
                "chain_ids": chain_ids,
            },
        )


def _batch(
    *,
    source_name: str,
    endpoint_name: str,
    extracted_at: datetime,
    status: str,
    records: list[DefiLlamaPoolRecord],
    data: list[dict[str, Any]],
    details: dict[str, Any] | None = None,
) -> ExtractBatch:
    raw_payload = {
        "status": status,
        "record_count": len(records),
        "details": details or {},
        "data": data,
    }
    raw_payload["payload_hash"] = _hash_payload(raw_payload)
    return ExtractBatch(
        run_id=f"{source_name}-{uuid4()}",
        source_name=source_name,
        endpoint_name=endpoint_name,
        extracted_at=extracted_at,
        records=records,
        raw_payload=raw_payload,
    )


def _empty_batch(
    *,
    source_name: str,
    endpoint_name: str,
    extracted_at: datetime,
    status: str,
    details: dict[str, Any],
) -> ExtractBatch:
    return _batch(
        source_name=source_name,
        endpoint_name=endpoint_name,
        extracted_at=extracted_at,
        status=status,
        records=[],
        data=[],
        details=details,
    )


def _hash_payload(payload: dict[str, Any]) -> str:
    encoded = json.dumps(payload, sort_keys=True, default=str).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()


def _is_live_beefy_vault(vault: dict[str, Any]) -> bool:
    status = _clean_str(vault.get("status"))
    return status is None or status.lower() in {"active", "eol"}


def _flatten_beefy_tvl(payload: Any) -> dict[str, float | None]:
    if not isinstance(payload, dict):
        return {}

    flattened: dict[str, float | None] = {}
    for key, value in payload.items():
        if isinstance(value, dict):
            for vault_id, tvl_usd in value.items():
                flattened[str(vault_id)] = _as_float(tvl_usd)
        else:
            flattened[str(key)] = _as_float(value)
    return flattened


def _lido_steth_record(
    apr_payload: Any,
    stats_payload: Any,
    price_payload: Any,
) -> DefiLlamaPoolRecord | None:
    if not isinstance(apr_payload, dict):
        return None

    data_value = apr_payload.get("data")
    data: dict[str, Any] = data_value if isinstance(data_value, dict) else {}
    meta_value = apr_payload.get("meta")
    meta: dict[str, Any] = meta_value if isinstance(meta_value, dict) else {}

    apy_total = _lido_apr_value(data)
    if apy_total is None:
        return None

    token_address = _clean_str(meta.get("address"))
    symbol = _clean_str(meta.get("symbol")) or "stETH"
    chain_id = _as_int(meta.get("chainId")) or 1
    chain_name = CHAIN_ID_NAMES.get(chain_id, str(chain_id))
    source_pool_id = (
        f"{chain_id}:{token_address.lower()}" if token_address else f"{chain_id}:lido-steth"
    )

    normalized = {
        "pool": source_pool_id,
        "chain": chain_name,
        "project": "Lido",
        "symbol": symbol,
        "tvlUsd": _lido_tvl_usd(stats_payload, price_payload),
        "apy": apy_total,
        "apyBase": apy_total,
        "underlyingTokens": [token_address] if token_address else ["ETH"],
        "rewardTokens": [],
        "stablecoin": False,
        "exposure": "liquid_staking",
        "category": "staking",
    }
    return DefiLlamaPoolRecord.model_validate(normalized)


def _lido_apr_value(data: dict[str, Any]) -> float | None:
    direct_value = _decimal_rate_to_percent(data.get("smaApr"))
    if direct_value is not None:
        return direct_value

    fallback_value = _decimal_rate_to_percent(data.get("apr"))
    if fallback_value is not None:
        return fallback_value

    aprs = data.get("aprs")
    if not isinstance(aprs, list) or not aprs:
        return None

    latest_sample = aprs[-1]
    if not isinstance(latest_sample, dict):
        return None
    return _decimal_rate_to_percent(latest_sample.get("apr"))


def _lido_tvl_usd(stats_payload: Any, price_payload: Any) -> float | None:
    direct_tvl = _nested_float(
        stats_payload,
        ("data", "tvlUsd"),
        ("data", "totalValueLockedUSD"),
        ("data", "totalPooledEtherUsd"),
    )
    if direct_tvl is not None:
        return direct_tvl

    total_eth = _nested_float(
        stats_payload,
        ("data", "totalPooledEther"),
        ("data", "totalPooledEth"),
        ("data", "totalSupply"),
        ("data", "stethTotalSupply"),
    )
    price_usd = _nested_float(
        price_payload,
        ("data", "price"),
        ("data", "priceUsd"),
        ("data", "usd"),
        ("data", "amount"),
    )
    if total_eth is None or price_usd is None:
        return None

    if total_eth > 1_000_000_000_000:
        total_eth /= 1_000_000_000_000_000_000
    return round(total_eth * price_usd, 6)


def _graphql_items(payload: Any, root_field: str) -> list[Any]:
    if not isinstance(payload, dict):
        return []
    data = payload.get("data")
    if not isinstance(data, dict):
        return []
    root = data.get(root_field)
    if not isinstance(root, dict):
        return []
    items = root.get("items")
    return items if isinstance(items, list) else []


def _parse_chain_ids(raw_value: str) -> list[int]:
    chain_ids: list[int] = []
    for value in raw_value.split(","):
        cleaned = value.strip()
        if not cleaned:
            continue
        try:
            chain_ids.append(int(cleaned))
        except ValueError:
            continue
    return chain_ids or [1, 8453]


def _clean_str(value: Any) -> str | None:
    if value is None:
        return None
    cleaned = str(value).strip()
    return cleaned or None


def _string_list(value: Any) -> list[str]:
    if isinstance(value, list):
        return [str(item).strip() for item in value if str(item).strip()]
    if isinstance(value, str) and value.strip():
        return [value.strip()]
    return []


def _as_float(value: Any) -> float | None:
    if value is None:
        return None
    try:
        return float(value)
    except (TypeError, ValueError):
        return None


def _as_int(value: Any) -> int | None:
    if value is None:
        return None
    try:
        return int(value)
    except (TypeError, ValueError):
        return None


def _nested_float(payload: Any, *paths: tuple[str, ...]) -> float | None:
    if not isinstance(payload, dict):
        return None

    for path in paths:
        current: Any = payload
        for key in path:
            if not isinstance(current, dict):
                current = None
                break
            current = current.get(key)
        numeric = _as_float(current)
        if numeric is not None:
            return numeric
    return None


def _decimal_rate_to_percent(value: Any) -> float | None:
    numeric = _as_float(value)
    if numeric is None:
        return None
    if not isfinite(numeric):
        return None
    if abs(numeric) <= 1:
        numeric *= 100
    if abs(numeric) > MAX_STORABLE_APY_PERCENT:
        numeric = copysign(MAX_STORABLE_APY_PERCENT, numeric)
    return round(numeric, 6)


def _looks_stable_assets(symbols: list[str]) -> bool:
    if not symbols:
        return False
    normalized = [_normalize_symbol(symbol) for symbol in symbols if symbol]
    return bool(normalized) and all(symbol in STABLE_ASSET_SYMBOLS for symbol in normalized)


def _normalize_symbol(value: str) -> str:
    cleaned = value.upper().replace("-", " ").replace("/", " ")
    parts = [part for part in cleaned.split() if part]
    if len(parts) == 1:
        return parts[0]
    stable_parts = [part for part in parts if part in STABLE_ASSET_SYMBOLS]
    return stable_parts[0] if len(stable_parts) == 1 else cleaned.replace(" ", "-")


def _reward_apr(row: Any) -> Any:
    return row.get("supplyApr") if isinstance(row, dict) else None


def _reward_tokens(rows: list[Any]) -> list[str]:
    tokens: list[str] = []
    for row in rows:
        if not isinstance(row, dict):
            continue
        asset = row.get("asset")
        if not isinstance(asset, dict):
            continue
        token = _clean_str(asset.get("address")) or _clean_str(asset.get("symbol"))
        if token is not None:
            tokens.append(token)
    return tokens
