from defi_yield_aggregator.clients.supplementary_sources import (
    TheGraphClient,
    parse_rpc_quantity,
)
from defi_yield_aggregator.settings import Settings


class FakeResponse:
    def __init__(self, payload: dict[str, object]) -> None:
        self._payload = payload

    def raise_for_status(self) -> None:
        return None

    def json(self) -> dict[str, object]:
        return self._payload


def test_parse_rpc_quantity_converts_hex_block_number() -> None:
    assert parse_rpc_quantity("0x10") == 16
    assert parse_rpc_quantity("0x0") == 0


def test_parse_rpc_quantity_rejects_invalid_values() -> None:
    assert parse_rpc_quantity(None) is None
    assert parse_rpc_quantity("10") is None
    assert parse_rpc_quantity("0xnot-a-number") is None


def test_thegraph_client_reports_not_configured_without_endpoint() -> None:
    settings = Settings(
        thegraph_graphql_url="",
        thegraph_api_key="",
        thegraph_subgraph_id="",
        rpc_ethereum_url="",
    )

    record = TheGraphClient(settings).fetch_subgraph_meta()

    assert record.source_name == "thegraph"
    assert record.status == "warning_not_configured"
    assert record.record_count == 0


def test_thegraph_client_queries_gateway_and_extracts_uniswap_context(monkeypatch) -> None:
    calls: list[dict[str, object]] = []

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
                    "_meta": {
                        "deployment": "QmDemo",
                        "block": {
                            "number": 123,
                            "hash": "0xabc",
                            "timestamp": 1_700_000_000,
                        },
                    },
                    "factory": {
                        "id": "0x1f98431c8ad98523631ae4a59f267346ea31f984",
                        "poolCount": "100",
                        "txCount": "200",
                        "totalVolumeUSD": "300.5",
                        "totalValueLockedUSD": "400.5",
                    },
                }
            }
        )

    monkeypatch.setattr(
        "defi_yield_aggregator.clients.supplementary_sources.httpx.post",
        fake_post,
    )
    settings = Settings(
        thegraph_api_key='"Bearer demo-key"',
        thegraph_subgraph_id="demo-subgraph",
        thegraph_gateway_url="https://gateway.thegraph.com/api",
        rpc_ethereum_url="",
    )

    record = TheGraphClient(settings).fetch_subgraph_meta()

    assert record.status == "ok"
    assert record.record_count == 1
    assert record.details["endpoint_mode"] == "gateway_subgraph_id"
    assert record.details["block_number"] == 123
    assert record.details["protocol_name"] == "Uniswap V3"
    assert record.details["factory_pool_count"] == "100"
    assert calls[0]["url"] == "https://gateway.thegraph.com/api/demo-key/subgraphs/id/demo-subgraph"


def test_thegraph_client_reports_graphql_errors(monkeypatch) -> None:
    def fake_post(
        url: str,
        json: dict[str, object],
        headers: dict[str, str],
        timeout: int,
    ) -> FakeResponse:
        return FakeResponse({"errors": [{"message": "bad query"}]})

    monkeypatch.setattr(
        "defi_yield_aggregator.clients.supplementary_sources.httpx.post",
        fake_post,
    )
    settings = Settings(thegraph_graphql_url="https://example.test/subgraph", rpc_ethereum_url="")

    record = TheGraphClient(settings).fetch_subgraph_meta()

    assert record.status == "warning_error"
    assert record.details["endpoint_mode"] == "explicit_url"


def test_thegraph_client_adds_hint_for_malformed_api_key(monkeypatch) -> None:
    def fake_post(
        url: str,
        json: dict[str, object],
        headers: dict[str, str],
        timeout: int,
    ) -> FakeResponse:
        return FakeResponse({"errors": [{"message": "auth error: malformed API key"}]})

    monkeypatch.setattr(
        "defi_yield_aggregator.clients.supplementary_sources.httpx.post",
        fake_post,
    )
    settings = Settings(
        thegraph_api_key="server_demo",
        thegraph_subgraph_id="demo-subgraph",
        rpc_ethereum_url="",
    )

    record = TheGraphClient(settings).fetch_subgraph_meta()

    assert record.status == "warning_error"
    assert "Subgraph Studio API key" in str(record.details["hint"])
