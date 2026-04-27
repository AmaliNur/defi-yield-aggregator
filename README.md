# DeFi Yield Aggregator

Учебно-практический ETL/BI-проект для ВКР: система собирает данные о доходности DeFi-пулов, нормализует их в PostgreSQL, обогащает quality/risk метриками и показывает результат в Apache Superset.

Проект собран как воспроизводимый demo-стенд: его можно поднять локально через Docker Compose, запустить Dagster-пайплайн, собрать Superset-дашборд и проверить результат через smoke-check команды.

## Содержание

- [Что Реализовано](#что-реализовано)
- [Архитектура](#архитектура)
- [Быстрый Запуск](#быстрый-запуск)
- [Интерфейсы](#интерфейсы)
- [Поток Данных](#поток-данных)
- [Superset Dashboard](#superset-dashboard)
- [Дополнительные Источники](#дополнительные-источники)
- [Проверки](#проверки)
- [Структура Проекта](#структура-проекта)
- [Документация](#документация)

## Что Реализовано

- Docker Compose стенд для PostgreSQL, Dagster и Apache Superset.
- Сквозной ETL-пайплайн на Dagster assets.
- Основной источник данных: DeFiLlama Yields API.
- Дополнительные source-checks через The Graph и Ethereum JSON-RPC.
- Аналитическое хранилище со слоями `raw`, `stg`, `int`, `mart`.
- Идемпотентная загрузка raw payload-ов и upsert-операции в staging.
- Enrichment слой с rolling-метриками, `quality_score`, `risk_level` и health-сигналами.
- BI-витрины для сравнения протоколов, поиска возможностей и контроля свежести данных.
- Superset dashboard с 13 графиками и 5 тематическими вкладками.
- Read-only доступ Superset к аналитической базе через роль `superset_read`.
- Unit-тесты, Ruff и MyPy для проверки критичной логики проекта.

## Архитектура

![Контекстная архитектура проекта](docs/image.png)

Основные сервисы:

| Сервис | Назначение | URL / Port |
| --- | --- | --- |
| PostgreSQL | Хранилище analytics, Dagster storage и Superset metadata | `localhost:55432` |
| Dagster webserver | UI для запуска и мониторинга assets | `http://localhost:3000` |
| Dagster daemon | Выполнение schedule и фоновых процессов | internal |
| Superset | BI-интерфейс и dashboard | `http://localhost:8088` |
| Superset bootstrap | Одноразовое создание datasets, charts и dashboard | Docker profile `bootstrap` |

## Быстрый Запуск

### 1. Подготовить переменные окружения

PowerShell:

```powershell
Copy-Item .env.example .env
```

Linux/macOS:

```bash
cp .env.example .env
```

Файл `.env` уже содержит рабочие demo-значения. Реальные API keys добавляются только туда и не должны попадать в git.

### 2. Поднять Docker-стенд

```powershell
docker compose up --build -d
```

Проверить состояние контейнеров:

```powershell
docker compose ps
```

### 3. Применить схему, если стенд уже запускался раньше

Если PostgreSQL volume был создан до последних изменений схемы, выполните:

```powershell
make apply-schema
```

Для полностью чистого первого запуска этот шаг обычно не нужен: DDL-скрипты применяются автоматически при инициализации PostgreSQL.

### 4. Запустить ETL

```powershell
make run-etl
```

Команда запускает Dagster job `hourly_defillama_sync`, который материализует все assets: DeFiLlama, The Graph/RPC checks, staging, enrichment и mart-витрины.

### 5. Собрать Superset dashboard

```powershell
make bootstrap-superset
```

Bootstrap создает подключение к analytics DB, datasets, 13 charts и dashboard `DeFi Yield Aggregator`.

### 6. Проверить demo-стенд

```powershell
make verify-demo
```

Проверка включает состояние Docker services, unit-тесты, наличие данных в `stg/int/mart` и количество объектов Superset.

## Интерфейсы

| Интерфейс | Адрес | Примечание |
| --- | --- | --- |
| Dagster UI | `http://localhost:3000` | Asset graph, runs, schedules |
| Superset | `http://localhost:8088` | Логин `admin`, пароль `admin` по умолчанию |
| PostgreSQL | `localhost:55432` | Пользователь `postgres`, пароль `postgres` для локальной диагностики |

При ручной проверке удобно сначала открыть Dagster, убедиться в успешном run, затем перейти в Superset dashboard.

## Поток Данных

```text
DeFiLlama API
    -> raw.defillama_pool_payloads
    -> stg.protocols
    -> stg.chains
    -> stg.pools
    -> stg.yield_snapshots
    -> int.yield_snapshots_enriched
    -> mart.pool_latest
    -> mart.pool_yield_daily
    -> mart.protocol_yield_daily
    -> mart.pool_health_signals
    -> mart.pool_opportunities_latest
    -> mart.data_freshness
    -> Superset dashboard

The Graph / Ethereum RPC
    -> raw Dagster context assets
    -> mart.data_freshness
    -> Superset System Health tab
```

Слои хранилища:

| Слой | Назначение |
| --- | --- |
| `raw` | Сохранение исходного payload-а для трассируемости и воспроизводимости |
| `stg` | Нормализованные справочники и факты без сложной аналитики |
| `int` | Обогащенные snapshot-ы с quality/risk логикой |
| `mart` | Готовые BI-витрины для Superset и demo-checks |

## Superset Dashboard

Dashboard называется `DeFi Yield Aggregator` и состоит из 5 вкладок:

| Вкладка | Что Показывает |
| --- | --- |
| Yield Overview | Количество пулов, общий TVL, средняя APY по сетям, динамика APY |
| Protocol Comparison | Сравнение протоколов и сетей по доходности, качеству и риску |
| Risk & Quality | Health-сигналы, уровни риска и распределение quality score |
| Opportunities | Top opportunities и bucket-ы `core`, `promising`, `speculative`, `watchlist` |
| System Health | Свежесть данных по DeFiLlama, The Graph и Ethereum RPC |

Superset подключается к аналитическим витринам через read-only DSN:

```dotenv
SUPERSET_ANALYTICS_DB_URI=postgresql+psycopg2://superset_read:superset_read@postgres:5432/analytics
```

## Дополнительные Источники

DeFiLlama остается основным источником доходностей. The Graph и Ethereum RPC добавлены как безопасное расширение: они проверяют доступность внешних источников и записывают результат в `mart.data_freshness`, не ломая основной ETL при ошибках.

### Ethereum RPC

По умолчанию используется публичный RPC endpoint:

```dotenv
RPC_ETHEREUM_URL=https://ethereum-rpc.publicnode.com
RPC_CHAIN_NAME=ethereum
```

Пайплайн выполняет JSON-RPC метод `eth_blockNumber` и сохраняет текущую высоту блока.

### The Graph

Можно использовать прямой GraphQL URL:

```dotenv
THEGRAPH_GRAPHQL_URL=https://example-subgraph-endpoint/graphql
```

Либо gateway-режим:

```dotenv
THEGRAPH_GATEWAY_URL=https://gateway.thegraph.com/api
THEGRAPH_API_KEY=your_subgraph_studio_api_key
THEGRAPH_SUBGRAPH_ID=5zvR82QoaXYFyDEKLZ9t6v9adgnptxYpKpSbxtgVENFV
```

Если ключ не настроен или endpoint возвращает ошибку, Dagster job продолжит работу, а в `mart.data_freshness` появится статус `warning_not_configured` или `warning_error`.

## Проверки

Основные проверки запускаются внутри Docker-образа проекта:

```powershell
docker compose exec -T dagster-code python -m pytest
docker compose exec -T dagster-code python -m ruff check src tests
docker compose exec -T dagster-code python -m mypy src
```

Полный demo smoke-check:

```powershell
make verify-demo
```

Полезные Makefile-команды:

| Команда | Назначение |
| --- | --- |
| `make up` | Собрать и поднять стек |
| `make down` | Остановить стек |
| `make logs` | Смотреть логи сервисов |
| `make apply-schema` | Применить DDL к существующему PostgreSQL volume |
| `make run-etl` | Запустить Dagster ETL job |
| `make start-schedule` | Включить hourly schedule |
| `make bootstrap-superset` | Создать Superset dashboard |
| `make verify-demo` | Проверить демо-стенд end-to-end |

## Структура Проекта

```text
conf/
  dagster/                 Dagster home и workspace config
  superset/                Superset config

scripts/
  bootstrap_superset.py    Автоматическое создание datasets, charts и dashboard
  analytics_snapshot_report.sql
  extract_pdf_text.py

sql/init/
  00-bootstrap-roles.sql
  01-create-databases.sql
  02-analytics-schema.sql
  03-analytics-int-layer.sql
  04-analytics-comparison-layer.sql
  05-superset-read-access.sql

src/defi_yield_aggregator/
  assets/                  Dagster assets
  clients/                 DeFiLlama, The Graph и RPC clients
  models/                  Pydantic-модели
  repository/              SQL-запись и пересборка витрин
  transforms/              Нормализация, enrichment, scoring
  settings.py              Конфигурация через env vars

tests/                     Unit-тесты
```

## Документация

Подробное техническое описание находится здесь:

```text
docs/technical_documentation.md
```

В документе описаны архитектура, модель данных, Dagster assets, Superset bootstrap, логика quality/risk/opportunity score, эксплуатационные команды и ограничения текущей версии.

## Статус

Проект готов для ВКР/демо: стек поднимается в Docker, данные загружаются, витрины пересобираются, dashboard создается автоматически, дополнительные источники работают как контролируемые health-checks, а воспроизводимость подтверждается `make verify-demo`.
