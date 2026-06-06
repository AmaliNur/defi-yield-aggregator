from typing import Any

from defi_yield_aggregator.clients.yield_sources import BeefyClient, LidoClient, MorphoClient
from defi_yield_aggregator.settings import Settings


class FakeResponse:
    def __init__(self, payload: object) -> None:
        self._payload = payload

    def raise_for_status(self) -> None:
        return None

    def json(self) -> object:
        return self._payload


def test_beefy_client_normalizes_vault_apy_and_tvl(monkeypatch) -> None:
    payloads: dict[str, object] = {
        "/vaults": [
            {
                "id": "curve-usdc-dai",
                "chain": "ethereum",
                "status": "active",
                "token": "USDC-DAI LP",
                "assets": ["USDC", "DAI"],
                "strategyType": "lp",
            }
        ],
        "/apy": {"curve-usdc-dai": 0.037},
        "/tvl": {"1": {"curve-usdc-dai": 123456.78}},
    }

    def fake_get(self: object, path: str) -> FakeResponse:
        return FakeResponse(payloads[path])

    monkeypatch.setattr(
        "defi_yield_aggregator.clients.yield_sources.httpx.Client.get",
        fake_get,
    )

    batch = BeefyClient(Settings(rpc_ethereum_url="")).fetch_vaults()

    assert batch.source_name == "beefy"
    assert batch.raw_payload["status"] == "ok"
    assert len(batch.records) == 1
    record = batch.records[0]
    assert record.source_pool_id == "curve-usdc-dai"
    assert record.protocol_name == "Beefy"
    assert record.chain_name == "ethereum"
    assert record.tvl_usd == 123456.78
    assert record.apy_total_reported == 3.7
    assert record.stablecoin is True


def test_beefy_client_returns_warning_batch_on_http_error(monkeypatch) -> None:
    def fake_get(self: object, path: str) -> FakeResponse:
        raise ValueError("bad payload")

    monkeypatch.setattr(
        "defi_yield_aggregator.clients.yield_sources.httpx.Client.get",
        fake_get,
    )

    batch = BeefyClient(Settings(rpc_ethereum_url="")).fetch_vaults()

    assert batch.source_name == "beefy"
    assert batch.raw_payload["status"] == "warning_error"
    assert batch.records == []


def test_beefy_client_caps_extreme_apy_for_existing_numeric_schema(monkeypatch) -> None:
    payloads: dict[str, object] = {
        "/vaults": [
            {
                "id": "wild-vault",
                "chain": "ethereum",
                "status": "active",
                "token": "WILD",
                "assets": ["WILD"],
            }
        ],
        "/apy": {"wild-vault": 9_999_999.0},
        "/tvl": {"1": {"wild-vault": 1000.0}},
    }

    def fake_get(self: object, path: str) -> FakeResponse:
        return FakeResponse(payloads[path])

    monkeypatch.setattr(
        "defi_yield_aggregator.clients.yield_sources.httpx.Client.get",
        fake_get,
    )

    batch = BeefyClient(Settings(rpc_ethereum_url="")).fetch_vaults()

    assert batch.records[0].apy_total_reported == 999999.0


def test_lido_client_normalizes_steth_sma_apr(monkeypatch) -> None:
    payloads: dict[str, object] = {
        "/apr/sma": {
            "data": {
                "aprs": [
                    {"timeUnix": 1_700_000_000, "apr": 3.1},
                    {"timeUnix": 1_700_086_400, "apr": 3.3},
                ],
                "smaApr": 3.2,
            },
            "meta": {
                "symbol": "stETH",
                "address": "0xae7ab96520DE3A18E5e111B5EaAb095312D7fE84",
                "chainId": 1,
            },
        },
        "/stats": {"data": {"totalPooledEther": "1000"}},
        "/price": {"data": {"price": "2000.50"}},
    }

    def fake_get(self: object, path: str) -> FakeResponse:
        return FakeResponse(payloads[path])

    monkeypatch.setattr(
        "defi_yield_aggregator.clients.yield_sources.httpx.Client.get",
        fake_get,
    )

    batch = LidoClient(
        Settings(
            rpc_ethereum_url="",
            lido_steth_apr_sma_path="/apr/sma",
            lido_steth_stats_path="/stats",
            lido_steth_price_path="/price",
        )
    ).fetch_steth_apr()

    assert batch.source_name == "lido"
    assert batch.raw_payload["status"] == "ok"
    assert len(batch.records) == 1
    record = batch.records[0]
    assert record.source_pool_id == "1:0xae7ab96520de3a18e5e111b5eaab095312d7fe84"
    assert record.protocol_name == "Lido"
    assert record.chain_name == "Ethereum"
    assert record.symbol == "stETH"
    assert record.tvl_usd == 2000500.0
    assert record.apy_total_reported == 3.2
    assert record.apy_base == 3.2
    assert record.exposure == "liquid_staking"
    assert record.category == "staking"


def test_lido_client_returns_warning_batch_on_apr_error(monkeypatch) -> None:
    def fake_get(self: object, path: str) -> FakeResponse:
        raise ValueError("bad payload")

    monkeypatch.setattr(
        "defi_yield_aggregator.clients.yield_sources.httpx.Client.get",
        fake_get,
    )

    batch = LidoClient(Settings(rpc_ethereum_url="")).fetch_steth_apr()

    assert batch.source_name == "lido"
    assert batch.raw_payload["status"] == "warning_error"
    assert batch.records == []


def test_morpho_client_normalizes_graphql_vaults(monkeypatch) -> None:
    calls: list[dict[str, Any]] = []

    def fake_post(
        url: str,
        json: dict[str, object],
        headers: dict[str, str],
        timeout: int,
    ) -> FakeResponse:
        calls.append({"url": url, "json": json, "headers": headers, "timeout": timeout})
        return FakeResponse(
            {
                "data": {
                    "vaultV2s": {
                        "items": [
                            {
                                "address": "0xABCDEF",
                                "symbol": "USDC Vault",
                                "name": "USDC Core Vault",
                                "listed": True,
                                "totalAssetsUsd": "1000000.50",
                                "liquidityUsd": "900000.00",
                                "avgNetApy": 0.052,
                                "avgNetApyExcludingRewards": 0.04,
                                "asset": {
                                    "address": "0xA0b86991c6218b36c1d19D4a2e9Eb0cE3606eB48",
                                    "symbol": "USDC",
                                },
                                "chain": {"id": 8453, "network": "base"},
                                "rewards": [
                                    {
                                        "supplyApr": 0.005,
                                        "asset": {"address": "0xReward", "symbol": "MORPHO"},
                                    }
                                ],
                            }
                        ]
                    }
                }
            }
        )

    monkeypatch.setattr(
        "defi_yield_aggregator.clients.yield_sources.httpx.post",
        fake_post,
    )

    batch = MorphoClient(Settings(rpc_ethereum_url="", morpho_chain_ids="1,8453")).fetch_vaults()

    assert batch.source_name == "morpho"
    assert batch.raw_payload["status"] == "ok"
    assert len(batch.records) == 1
    record = batch.records[0]
    assert record.source_pool_id == "8453:0xabcdef"
    assert record.protocol_name == "Morpho"
    assert record.chain_name == "base"
    assert record.tvl_usd == 1000000.50
    assert record.apy_total_reported == 5.2
    assert record.apy_base == 4.0
    assert record.apy_reward == 0.5
    assert record.stablecoin is True
    assert calls[0]["url"] == "https://api.morpho.org/graphql"


def test_morpho_client_returns_warning_batch_on_graphql_errors(monkeypatch) -> None:
    def fake_post(
        url: str,
        json: dict[str, object],
        headers: dict[str, str],
        timeout: int,
    ) -> FakeResponse:
        return FakeResponse({"errors": [{"message": "bad query"}]})

    monkeypatch.setattr(
        "defi_yield_aggregator.clients.yield_sources.httpx.post",
        fake_post,
    )

    batch = MorphoClient(Settings(rpc_ethereum_url="")).fetch_vaults()

    assert batch.source_name == "morpho"
    assert batch.raw_payload["status"] == "warning_error"
    assert batch.records == []
