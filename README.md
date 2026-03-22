# DeFi Yield Aggregator

Учебно-практический ETL-проект для агрегации данных о доходности DeFi-протоколов на базе **Dagster**, **PostgreSQL** и **Apache Superset**.

## Что уже реализовано

- чистая структура проекта с Python package layout
- Docker Compose-стенд для PostgreSQL, Dagster и Superset
- первый сквозной ETL-конвейер на основе **DeFiLlama**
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
```

## Быстрый запуск

1. Скопируйте шаблон переменных окружения:

   ```bash
   cp .env.example .env
   ```

2. Поднимите стек сервисов:

   ```bash
   docker compose up --build
   ```

3. Откройте интерфейсы:

   - Dagster UI: `http://localhost:3000`
   - Superset: `http://localhost:8088`

## Начальный Dagster-процесс

Первая версия конвейера реализует устойчивый MVP:

- получает список yield-пулов из DeFiLlama
- сохраняет исходный payload целиком для воспроизводимости
- нормализует данные в канонические справочники и снимки
- пересобирает готовые BI-витрины

## Структура репозитория

```text
conf/                 конфигурация сервисов
sql/init/             bootstrap DDL для PostgreSQL
src/                  исходный код приложения
tests/                лёгкие unit-тесты
```

## Примечания

- Метаданные Superset хранятся в отдельной базе PostgreSQL.
- Аналитическое хранилище находится в базе `analytics` и использует схемы `raw`, `stg` и `mart`.
- Текущая версия проекта намеренно делает ставку на устойчивость и прозрачность, а не на максимальный охват источников.
