# DeFi Yield Aggregator

[![CI](https://github.com/AmaliNur/defi-yield-aggregator/actions/workflows/ci.yml/badge.svg)](https://github.com/AmaliNur/defi-yield-aggregator/actions/workflows/ci.yml)
![Python](https://img.shields.io/badge/Python-3.11-3776AB?logo=python&logoColor=white)
![Dagster](https://img.shields.io/badge/Dagster-1.9-654FF0)
![PostgreSQL](https://img.shields.io/badge/PostgreSQL-15-4169E1?logo=postgresql&logoColor=white)
![Superset](https://img.shields.io/badge/Apache%20Superset-4.1-20A6C9)
[![License: MIT](https://img.shields.io/badge/License-MIT-green.svg)](LICENSE)

**English** | [Русский](README.ru.md)

An end-to-end data platform that collects DeFi yield data from several public APIs, normalizes it in PostgreSQL, scores every pool for data quality and risk, and serves the result as a ready-made Superset dashboard. The whole stack runs locally with Docker Compose.

![Superset dashboard: top opportunities](docs/screenshots/superset-opportunities.png)

## Why

DeFi yields are spread across hundreds of protocols, and the raw numbers are misleading: some pools report an APY of 999,999% or more with zero liquidity. This project brings the sources into one model and answers three questions:

- Where is the yield, by protocol and by chain?
- Which numbers can be trusted, and which are outliers, illiquid, or incomplete?
- Which pools look best once yield, liquidity, stability, and risk are weighed together?

One pipeline run on December 30, 2026:

| Pools | Protocols | Chains | Dagster assets | Run time |
| ---: | ---: | ---: | ---: | ---: |
| 20,991 | 536 | 105 | 26 | 37 s |

## Architecture

```mermaid
flowchart LR
    subgraph Sources
        A[DeFiLlama]
        B[Beefy]
        C[Lido]
        D[Morpho GraphQL]
        E[The Graph]
        F[Ethereum RPC]
    end
    subgraph Dagster["Dagster: hourly job"]
        G[Extract and validate]
        H[Normalize]
        I[Enrich and score]
    end
    subgraph PG["PostgreSQL"]
        R[(raw)] --> S[(stg)] --> N[(int)] --> M[(mart)]
        Q[(mart.data_freshness)]
    end
    A & B & C & D --> G --> R
    G --> H --> S
    I --> N
    E & F -. health checks .-> Q
    M -->|read-only role| Z[Superset dashboard]
```

| Layer | Contents |
| --- | --- |
| `raw` | Original API payloads with a hash and run ID, for traceability |
| `stg` | Normalized protocols, chains, pools, and yield snapshots |
| `int` | Snapshots enriched with rolling metrics, a quality score, and a risk level |
| `mart` | BI tables: latest pools, daily yields, health signals, opportunities, source freshness |

![Dagster asset graph](docs/screenshots/dagster-asset-graph.png)

## Engineering highlights

- **Idempotent loads.** Raw payloads are deduplicated by hash, staging tables are upserted, and pool IDs are deterministic. Reprocessing a batch does not create duplicates, and each new run adds one time-stamped snapshot per pool.
- **Optional sources fail softly.** If Beefy, Lido, Morpho, The Graph, or the RPC endpoint is unavailable, the run continues and the problem is recorded in `mart.data_freshness`. DeFiLlama is the only required source.
- **Heavy work stays in the database.** Rolling averages, deltas, and volatility are computed with SQL window functions over a bounded history window, so the Python worker never loads the full history.
- **One contract for every source.** Each client converts its API into the same `ExtractBatch` model, so a new source needs no changes in enrichment or the dashboard.
- **Least-privilege BI access.** Superset connects through a role that can only read.
- **Dashboard as code.** One command creates the Superset connection, datasets, 12 charts, and the dashboard through the REST API.
- **Checked on every push.** Ruff, MyPy, and Pytest run in GitHub Actions.

## Scoring

**Quality score (0–100).** Each snapshot starts at 100 and loses points for problems in the data:

| Problem | Penalty |
| --- | ---: |
| TVL is missing or not positive | −45 |
| APY is missing | −30 |
| APY is above 100% | −25 |
| APY moved by more than 15 points since the previous snapshot | −15 |
| 7-day APY volatility is above 10 | −10 |
| TVL is below $10,000 | −10 |

The same rules set the risk level: `low`, `medium`, or `high`.

**Opportunity score (0–100).** This combines APY (up to 35 points, flat above 15% APY), quality (30), liquidity (15), and stability (10), plus 5 for stablecoin pools, minus penalties for risk and sudden APY moves. Pools are then grouped into `core` (75 and above), `promising` (55 and above), `speculative` (35 and above), and `watchlist`.

This is a transparent heuristic for exploring data, not financial advice.

## Dashboard

**Yield Overview:** pool count, total TVL, and average APY by chain. Averages cap APY at 100% so that a few extreme pools do not distort them.

![Yield Overview tab](docs/screenshots/superset-yield-overview.png)

**Protocol Comparison:** yield, quality, and high-risk pools by protocol and chain.

![Protocol Comparison tab](docs/screenshots/superset-protocol-comparison.png)

**Risk & Quality:** health signals, quality scores, and risk levels.

![Risk and Quality tab](docs/screenshots/superset-risk-quality.png)

The screenshots come from a fresh install after a single run. The trend charts fill in as hourly snapshots accumulate.

## Quick start

You need Docker with Compose and GNU Make. API keys are not required.

```bash
git clone https://github.com/AmaliNur/defi-yield-aggregator.git
cd defi-yield-aggregator
cp .env.example .env           # PowerShell: Copy-Item .env.example .env

make up                        # build and start the stack
make run-etl                   # load data and build the marts
make bootstrap-superset        # create the dashboard
make verify-demo               # check services, tests, row counts, and the dashboard
```

| Service | Address | Default login |
| --- | --- | --- |
| Superset | http://localhost:8088 | `admin` / `admin` |
| Dagster | http://localhost:3000 | none |
| PostgreSQL | `localhost:55432` | `postgres` / `postgres` |

These credentials are for local use only. Change them in `.env` and `docker-compose.yml` before exposing the stack.

To load data every hour, run `make start-schedule`. To enable the optional The Graph check, add `THEGRAPH_API_KEY` to `.env`. After updating an existing installation, run `make apply-schema`.

![Successful Dagster run](docs/screenshots/dagster-run.png)

## Development

```bash
docker compose exec -T dagster-code python -m pytest
docker compose exec -T dagster-code python -m ruff check src tests
docker compose exec -T dagster-code python -m mypy src
```

```text
src/defi_yield_aggregator/
  assets/        Dagster assets
  clients/       API, GraphQL, and RPC clients
  models/        Pydantic models
  transforms/    Normalization and scoring
  repository/    SQL writes and mart rebuilds
sql/init/        Database roles and schema
scripts/         Superset bootstrap and a report query
conf/            Dagster and Superset configuration
tests/           Unit tests
```

The [technical documentation](docs/technical_documentation.md) (in Russian) covers the data model, all assets, configuration, and operations.

## Limitations and next steps

- Total TVL is a sum across sources. A position can be counted twice, for example when both DeFiLlama and Beefy report it. Cross-source deduplication is the next modeling step.
- The enriched layer and marts cover the last 8 days by default (`ENRICHMENT_LOOKBACK_DAYS`). Older snapshots stay in `stg`.
- The quality rules exist in SQL for the pipeline and in Python for unit tests. An integration test against PostgreSQL would guarantee that they stay in sync.
- Monitoring is limited to the Dagster UI and the freshness table. Alerts are not implemented.

## License

[MIT](LICENSE)
