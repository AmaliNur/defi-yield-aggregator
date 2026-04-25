# DeFi Yield Aggregator

Учебно-практический ETL-проект для агрегации данных о доходности DeFi-протоколов на базе **Dagster**, **PostgreSQL** и **Apache Superset**.

## Что уже реализовано

- чистая структура проекта с Python package layout
- Docker Compose-стенд для PostgreSQL, Dagster и Superset
- первый сквозной ETL-конвейер на основе **DeFiLlama**
- дополнительные source-checks через **The Graph** и **Ethereum JSON-RPC**
- слои данных `raw / stg / int / mart`
- детерминированные канонические идентификаторы пулов
- идемпотентные upsert-операции и пересборка витрин
- enriched-обработка snapshot'ов с quality/risk сигналами
- базовые тесты для критичной логики нормализации

## Архитектура

```text
DeFiLlama API
    -> raw.defillama_pool_payloads
    -> stg.protocols / stg.chains / stg.pools / stg.yield_snapshots
    -> int.yield_snapshots_enriched
    -> mart.pool_latest / mart.pool_yield_daily / mart.protocol_yield_daily
    -> mart.pool_health_signals / mart.pool_opportunities_latest / mart.data_freshness
    -> Superset dashboards

The Graph / Ethereum RPC
    -> raw_thegraph_subgraph_meta / raw_ethereum_rpc_head
    -> mart.data_freshness
    -> Superset System Health
```

## Быстрый запуск

1. Скопируйте шаблон переменных окружения:

   ```bash
   cp .env.example .env
   ```

2. Поднимите стек сервисов:

   ```bash
   docker compose up --build -d
   ```

3. Если стенд уже запускался раньше с сохранёнными Docker volumes, примените
   идемпотентные DDL-скрипты:

   ```bash
   make apply-schema
   ```

4. Запустите ETL-конвейер и соберите Superset-дашборд:

   ```bash
   make run-etl
   make bootstrap-superset
   ```

5. При необходимости включите ежечасное расписание Dagster:

   ```bash
   make start-schedule
   ```

6. Проверьте демо-стенд:

   ```bash
   make verify-demo
   ```

7. Откройте интерфейсы:

   - Dagster UI: `http://localhost:3000`
   - Superset: `http://localhost:8088`

## Дополнительные источники

DeFiLlama остаётся основным источником доходностей. The Graph и Ethereum RPC
используются как лёгкое дополнение: они фиксируют состояние внешних источников
в `mart.data_freshness` и помогают показать, что система готова к расширению
за пределы одного API.

- RPC по умолчанию опрашивает `RPC_ETHEREUM_URL` методом `eth_blockNumber`.
- The Graph опрашивает `_meta` у subgraph-а. Для реального запроса задайте
  `THEGRAPH_GRAPHQL_URL` либо пару `THEGRAPH_API_KEY` + `THEGRAPH_SUBGRAPH_ID`.
- Demo config uses the Uniswap V3 mainnet subgraph ID
  `5zvR82QoaXYFyDEKLZ9t6v9adgnptxYpKpSbxtgVENFV`. Without `THEGRAPH_API_KEY`,
  the pipeline keeps running and records `warning_not_configured`; after setting the key,
  the The Graph row should switch to `ok` and include subgraph block/factory metrics in
  `mart.data_freshness.details`.
- `THEGRAPH_API_KEY` must be a Subgraph Studio API key for subgraph queries. Token API
  or server-prefixed keys are different credentials and will be reported by the pipeline
  as a The Graph auth warning.
- Если источник не настроен или недоступен, пайплайн не падает: в
  `mart.data_freshness` появится статус `warning_not_configured` или
  `warning_error`.

## Проверки разработки

Воспроизводимые проверки удобнее запускать внутри Docker-образа проекта:

```bash
docker compose exec -T dagster-code python -m pytest
docker compose exec -T dagster-code python -m ruff check src tests
docker compose exec -T dagster-code python -m mypy src
```

## Начальный Dagster-процесс

Первая версия конвейера реализует устойчивый MVP:

- получает список yield-пулов из DeFiLlama
- сохраняет исходный payload целиком для воспроизводимости
- нормализует данные в канонические справочники и снимки
- пересобирает готовые BI-витрины
- опрашивает дополнительные источники контекста The Graph/RPC и отражает их
  состояние в витрине свежести данных

## Структура репозитория

```text
conf/                 конфигурация сервисов
sql/init/             bootstrap DDL для PostgreSQL
src/                  исходный код приложения
tests/                лёгкие unit-тесты
```

## Примечания

- Метаданные Superset хранятся в отдельной базе PostgreSQL.
- Аналитическое хранилище находится в базе `analytics` и использует схемы `raw`, `stg`, `int` и `mart`.
- Superset читает аналитику через роль `superset_read` с правами только на `SELECT`.
- Текущая версия проекта намеренно делает ставку на устойчивость и прозрачность, а не на максимальный охват источников.
