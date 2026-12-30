# Техническая документация DeFi Yield Aggregator

## 1. Назначение проекта

DeFi Yield Aggregator - ETL и BI-система для анализа доходности DeFi-пулов. Она закрывает полный путь данных: получение из внешних API, нормализацию, обогащение, хранение в аналитической БД и визуализацию в Apache Superset.

Цель проекта - обеспечить воспроизводимый data pipeline, который можно поднять локально и проверить end-to-end: от внешнего источника до готового дашборда.

## 2. Основные возможности

| Возможность | Реализация |
| --- | --- |
| Оркестрация | Dagster assets, job `hourly_defillama_sync`, schedule `0 * * * *` |
| Хранилище | PostgreSQL, база `analytics`, слои `raw`, `stg`, `int`, `mart` |
| Основные источники доходности | DeFiLlama Yields API, Beefy API, Lido API, Morpho GraphQL API |
| Дополнительные источники контекста | The Graph gateway или прямой GraphQL URL, Ethereum JSON-RPC |
| BI | Apache Superset, 1 dashboard, 12 charts, 4 вкладки |
| Проверки | Pytest, Ruff и MyPy локально и в GitHub Actions, SQL smoke-checks через `make verify-demo` |
| Доступ BI к данным | Роль `superset_read` с read-only правами |

## 3. Контекстная архитектура

```mermaid
flowchart LR
    A[DeFiLlama] & B[Beefy] & C[Lido] & D[Morpho GraphQL] --> E[Dagster ETL]
    F[The Graph] & G[Ethereum RPC] -. проверка доступности .-> E
    E --> H[(PostgreSQL analytics)]
    H -->|роль superset_read| I[Superset datasets]
    I --> J[Dashboard DeFi Yield Aggregator]
```

Проект использует Docker Compose. Все ключевые сервисы поднимаются локально:

| Сервис | Назначение | Порт |
| --- | --- | --- |
| `postgres` | PostgreSQL для аналитики, Dagster storage и Superset metadata | `55432` |
| `dagster-code` | gRPC code location с определениями assets | внутренний `4000` |
| `dagster-webserver` | Dagster UI | `3000` |
| `dagster-daemon` | schedule и daemon-процессы Dagster | внутренний |
| `superset-init` | миграции Superset и создание admin-пользователя | внутренний |
| `superset` | BI-интерфейс | `8088` |
| `superset-bootstrap` | одноразовое создание datasets, charts и dashboard | profile `bootstrap` |

## 4. Поток данных

```mermaid
flowchart TD
    SRC[DeFiLlama, Beefy, Lido, Morpho] --> RAW[raw.defillama_pool_payloads]
    SRC --> REF[stg.protocols, stg.chains, stg.pools]
    SRC --> SNAP[stg.yield_snapshots]
    REF & SNAP --> INT[int.yield_snapshots_enriched]
    INT --> M1[mart.pool_latest]
    INT --> M2[mart.pool_yield_daily]
    INT --> M3[mart.protocol_yield_daily]
    INT --> M4[mart.pool_health_signals]
    INT --> M5[mart.pool_opportunities_latest]
    M1 & M2 & M3 & M4 & M5 --> BI[Superset]
    SRC --> FR[mart.data_freshness]
    CTX[The Graph, Ethereum RPC] --> FR
```

Пайплайн разделен на четыре слоя данных:

| Слой | Роль |
| --- | --- |
| `raw` | Сохранение исходного payload-а и трассируемость загрузки |
| `stg` | Нормализация справочников и фактов без сложной аналитики |
| `int` | Обогащение snapshot-ов rolling-метриками, качеством и риском |
| `mart` | Готовые витрины для BI и контрольных проверок |

## 5. Источники данных

### 5.1 DeFiLlama

DeFiLlama является основным источником. Клиент `DefiLlamaClient` обращается к `DEFILLAMA_BASE_URL` и `DEFILLAMA_POOLS_PATH`, получает список yield-пулов и преобразует ответ в `ExtractBatch`.

Что сохраняется:

| Данные | Куда попадает |
| --- | --- |
| Исходный JSON payload | `raw.defillama_pool_payloads` |
| Протоколы | `stg.protocols` |
| Сети | `stg.chains` |
| Пулы | `stg.pools` |
| Доходность и TVL | `stg.yield_snapshots` |
| Freshness-статус | `mart.data_freshness` |

Raw payload сохраняется с `payload_hash`. Для пары `source_name`, `endpoint_name`, `payload_hash` создан уникальный индекс, поэтому повторная загрузка того же payload-а не создает дубликаты.

### 5.2 Beefy API, Lido API и Morpho GraphQL

Beefy, Lido и Morpho добавлены как дополнительные источники доходности без изменения структуры хранилища. Клиенты приводят внешние payload-ы к общей модели `ExtractBatch` и записывают данные в уже существующие таблицы `stg.pools` и `stg.yield_snapshots`.

Что сохраняется:

| Источник | Данные | Куда попадает |
| --- | --- | --- |
| Beefy API | Vault id, chain, token/assets, APY, TVL | `raw.defillama_pool_payloads`, `stg.pools`, `stg.yield_snapshots` |
| Lido API | stETH token metadata, 7-day SMA APR, optional TVL | `raw.defillama_pool_payloads`, `stg.pools`, `stg.yield_snapshots` |
| Morpho GraphQL API | Vault address, chain id, asset, APY, rewards, TVL | `raw.defillama_pool_payloads`, `stg.pools`, `stg.yield_snapshots` |

Для Beefy используются публичные endpoint-ы `/vaults`, `/apy` и `/tvl`. По умолчанию загружается до 2000 активных или завершенных vaults, APY приводится к процентам, а TVL разворачивается из структуры, сгруппированной по chain id. Для Lido используется read-only endpoint `/v1/protocol/steth/apr/sma`; stats/price endpoint-ы подключены как необязательное TVL-обогащение. Для Morpho используется публичный GraphQL endpoint `MORPHO_GRAPHQL_URL`, по умолчанию с сетями Ethereum и Base.

Если внешний источник временно недоступен, клиент возвращает пустой batch со статусом `warning_error`, а не останавливает весь ETL.

### 5.3 The Graph

The Graph подключен как дополнительный источник контекста. Он не заменяет DeFiLlama и не является обязательным для успешного ETL. Его задача - выполнять обращение к GraphQL subgraph-ам и фиксировать состояние внешнего источника.

Поддерживаются два режима:

| Режим | Настройки |
| --- | --- |
| Прямой GraphQL endpoint | `THEGRAPH_GRAPHQL_URL` |
| Gateway endpoint | `THEGRAPH_GATEWAY_URL`, `THEGRAPH_API_KEY`, `THEGRAPH_SUBGRAPH_ID` |

По умолчанию в `.env.example` указан subgraph ID Uniswap V3 mainnet. Запрос берет `_meta` и базовые factory-метрики. Если ключ отсутствует, неверен или endpoint недоступен, пайплайн не падает. Вместо этого строка `thegraph` в `mart.data_freshness` получает статус `warning_not_configured` или `warning_error`.

Важно: для gateway-запросов нужен Subgraph Studio API key. Token API или server-prefixed ключи относятся к другому типу credentials и будут отражены как предупреждение.

### 5.4 Ethereum JSON-RPC

RPC-клиент выполняет минимальный on-chain запрос `eth_blockNumber` к `RPC_ETHEREUM_URL`. Результат сохраняется в `mart.data_freshness` как источник `ethereum_rpc`.

Это lightweight-проверка, а не полноценный on-chain enrichment. Она подтверждает работоспособность RPC-интеграции и не ломает основной ETL при ошибках внешнего endpoint-а.

## 6. Модель данных

### 6.1 Raw слой

| Таблица | Назначение |
| --- | --- |
| `raw.defillama_pool_payloads` | Хранит исходные ответы DeFiLlama, Beefy, Lido и Morpho, `run_id`, `extracted_at`, `payload_hash` и полный JSON |

Raw слой нужен для трассируемости: по нему видно, из какого payload-а построены downstream-таблицы.

### 6.2 Staging слой

| Таблица | Ключ | Назначение |
| --- | --- | --- |
| `stg.protocols` | `protocol_slug` | Справочник протоколов |
| `stg.chains` | `chain_slug` | Справочник сетей |
| `stg.pools` | `pool_id`, unique `source_name + source_pool_id` | Канонический справочник пулов |
| `stg.yield_snapshots` | `snapshot_ts + pool_id` | Факты TVL и APY на момент загрузки |

`pool_id` формируется детерминированно и переиспользуется при последующих загрузках. Это снижает риск появления дублей при небольших изменениях описательных полей во внешнем API.

### 6.3 Intermediate слой

| Таблица | Назначение |
| --- | --- |
| `int.yield_snapshots_enriched` | Snapshot-ы с rolling-метриками, quality score, risk level и техническими атрибутами |

Слой `int.yield_snapshots_enriched` пересобирается SQL-запросом с оконными функциями. Это снижает расход памяти Dagster worker-а: Python не загружает всю историю `stg.yield_snapshots`, а PostgreSQL считает rolling-метрики по ограниченному окну. Размер окна задает `ENRICHMENT_LOOKBACK_DAYS` (по умолчанию 8 дней), поэтому `int` и `mart` содержат данные только за этот период. Более старые snapshot-ы остаются в `stg.yield_snapshots`.

Enrichment добавляет:

| Поле | Смысл |
| --- | --- |
| `apy_delta_prev` | Изменение APY относительно предыдущего snapshot-а пула |
| `tvl_delta_prev` | Изменение TVL относительно предыдущего snapshot-а пула |
| `apy_avg_24h` | Средняя APY за последние 24 часа |
| `apy_avg_7d` | Средняя APY за 7 дней |
| `tvl_avg_7d` | Средний TVL за 7 дней |
| `apy_volatility_7d` | Волатильность APY за 7 дней |
| `quality_status` | Текстовый статус качества данных |
| `quality_score` | Числовая оценка качества от 0 до 100 |
| `risk_level` | `low`, `medium` или `high` |

### 6.4 Mart слой

| Витрина | Использование |
| --- | --- |
| `mart.pool_latest` | Текущее состояние каждого пула |
| `mart.pool_yield_daily` | Дневная агрегация по пулам |
| `mart.protocol_yield_daily` | Сравнение протоколов и сетей |
| `mart.pool_health_signals` | Операционные сигналы качества и риска |
| `mart.pool_opportunities_latest` | Рейтинг пулов по opportunity score |
| `mart.data_freshness` | Служебное состояние источников данных и lag загрузки |

Первые пять mart-таблиц являются основным контрактом для Superset. `mart.data_freshness` остается служебной таблицей администратора и не добавляется в публичный dashboard.

## 7. Логика качества, риска и возможностей

Качество и риск snapshot-а считаются по правилам в SQL: `AnalyticsRepository.rebuild_yield_snapshots_enriched`. Те же правила реализованы на Python в `transforms/defillama.py` и покрыты unit-тестами, поэтому при изменении порогов нужно править оба места. Health-сигналы и opportunity score считаются в `transforms/defillama.py`.

Основные правила:

| Условие | Эффект |
| --- | --- |
| TVL отсутствует или меньше/равен 0 | Сильное снижение score, статус `critical_invalid_tvl` |
| TVL меньше `10 000` USD | Предупреждение `warning_low_liquidity` |
| APY отсутствует | Предупреждение `warning_missing_apy` |
| Абсолютная APY выше `100` | Предупреждение `warning_extreme_apy` |
| Скачок APY выше `15` пунктов | Предупреждение `warning_apy_jump` |
| Волатильность APY выше `10` | Предупреждение `warning_high_volatility` |

Health-сигналы строятся по последнему состоянию пула:

| Signal | Значение |
| --- | --- |
| `needs_review` | Критичное качество или низкий score |
| `missing_yield` | Нет APY |
| `illiquid` | Низкая ликвидность |
| `high_yield` | Высокая APY при хорошем качестве и приемлемой волатильности |
| `volatile` | Высокая волатильность |
| `stable` | Нормальное состояние |

Opportunity score считается как сумма компонентов APY, качества, ликвидности, стабильности и stablecoin-бонуса с вычитанием штрафов за резкий тренд и риск. Итоговый score ограничен диапазоном от 0 до 100 и раскладывается на bucket-ы `core`, `promising`, `speculative`, `watchlist`.

## 8. Оркестрация Dagster

Все assets объявлены в `src/defi_yield_aggregator/definitions.py`.

| Asset | Группа | Назначение |
| --- | --- | --- |
| `raw_defillama_pools` | `raw` | Получение DeFiLlama payload-а |
| `stg_defillama_reference_data` | `stg` | Обновление протоколов, сетей и пулов |
| `stg_defillama_yield_snapshots` | `stg` | Запись snapshot-ов доходности |
| `raw_beefy_vaults` | `raw` | Получение Beefy vault payload-а |
| `stg_beefy_reference_data` | `stg` | Обновление справочников Beefy |
| `stg_beefy_yield_snapshots` | `stg` | Запись Beefy snapshot-ов доходности |
| `raw_lido_steth_apr` | `raw` | Получение Lido stETH APR payload-а |
| `stg_lido_reference_data` | `stg` | Обновление справочников Lido |
| `stg_lido_yield_snapshots` | `stg` | Запись Lido snapshot-ов доходности |
| `raw_morpho_vaults` | `raw` | Получение Morpho GraphQL payload-а |
| `stg_morpho_reference_data` | `stg` | Обновление справочников Morpho |
| `stg_morpho_yield_snapshots` | `stg` | Запись Morpho snapshot-ов доходности |
| `int_defillama_yield_snapshots_enriched` | `int` | Обогащение snapshot-ов |
| `mart_pool_latest` | `mart` | Последнее состояние пулов |
| `mart_pool_yield_daily` | `mart` | Дневная витрина по пулам |
| `mart_protocol_yield_daily` | `mart` | Дневная витрина по протоколам |
| `mart_pool_health_signals` | `mart` | Сигналы качества и риска |
| `mart_pool_opportunities_latest` | `mart` | Рейтинг возможностей |
| `mart_data_freshness` | `mart` | Freshness для DeFiLlama |
| `mart_beefy_data_freshness` | `mart` | Freshness для Beefy |
| `mart_lido_data_freshness` | `mart` | Freshness для Lido |
| `mart_morpho_data_freshness` | `mart` | Freshness для Morpho |
| `raw_thegraph_subgraph_meta` | `raw` | The Graph health-check |
| `raw_ethereum_rpc_head` | `raw` | RPC health-check |
| `mart_thegraph_data_freshness` | `mart` | Freshness для The Graph |
| `mart_ethereum_rpc_data_freshness` | `mart` | Freshness для Ethereum RPC |

Job `hourly_defillama_sync` выбирает все assets. Schedule запускает job каждый час по UTC.

## 9. Superset

Superset bootstrap находится в `scripts/bootstrap_superset.py` и выполняет следующие действия:

1. Ждет доступности Superset health endpoint.
2. Логинится под admin-пользователем.
3. Удаляет ранее созданный dashboard и charts этого проекта.
4. Создает подключение к аналитической БД `DeFi Analytics`.
5. Создает datasets для mart-витрин.
6. Создает 12 charts.
7. Создает dashboard `DeFi Yield Aggregator`.
8. Привязывает charts к dashboard через таблицу `dashboard_slices`.

Расположение графиков описано в константе `DASHBOARD_LAYOUT`: вкладки, строки, ширина в колонках сетки и высота. Средняя APY на графиках ограничена 100% для каждого пула, иначе единичные пулы с аномальной APY искажают среднее.

Superset подключается к `analytics` через `SUPERSET_ANALYTICS_DB_URI`, по умолчанию через роль `superset_read`. Эта роль получает только `SELECT` на схемы `stg`, `int` и `mart`.

## 10. Конфигурация

Основные переменные окружения находятся в `.env.example`.

| Переменная | Назначение |
| --- | --- |
| `ANALYTICS_DB_URL` | SQLAlchemy DSN для записи в базу `analytics` |
| `DAGSTER_POSTGRES_URL` | PostgreSQL storage для Dagster |
| `DEFILLAMA_BASE_URL` | Base URL DeFiLlama |
| `DEFILLAMA_POOLS_PATH` | Endpoint списка yield-пулов |
| `HTTP_TIMEOUT_SECONDS` | Таймаут HTTP-запросов |
| `HTTP_MAX_RETRIES` | Зарезервировано: значение читается, но повторы запросов пока не реализованы |
| `SNAPSHOT_FRESHNESS_THRESHOLD_MINUTES` | Порог свежести snapshot-а |
| `ENRICHMENT_LOOKBACK_DAYS` | Окно истории для SQL-пересборки enrichment-слоя |
| `BEEFY_BASE_URL` | Base URL Beefy API |
| `BEEFY_VAULTS_PATH` | Endpoint списка Beefy vaults |
| `BEEFY_APY_PATH` | Endpoint APY Beefy |
| `BEEFY_TVL_PATH` | Endpoint TVL Beefy |
| `BEEFY_MAX_VAULTS` | Максимальное число Beefy vaults за один run |
| `MORPHO_GRAPHQL_URL` | GraphQL endpoint Morpho API |
| `MORPHO_CHAIN_IDS` | Список chain id для Morpho vaults |
| `MORPHO_MAX_VAULTS` | Максимальное число Morpho vaults за один run |
| `LIDO_BASE_URL` | Base URL Lido API |
| `LIDO_STETH_APR_SMA_PATH` | Endpoint 7-day SMA APR для stETH |
| `LIDO_STETH_STATS_PATH` | Endpoint статистики stETH для optional TVL |
| `LIDO_STETH_PRICE_PATH` | Endpoint цены stETH для optional TVL |
| `THEGRAPH_GRAPHQL_URL` | Прямой GraphQL endpoint, если не используется gateway |
| `THEGRAPH_GATEWAY_URL` | Gateway base URL The Graph |
| `THEGRAPH_API_KEY` | API key The Graph для gateway-запросов |
| `THEGRAPH_SUBGRAPH_ID` | ID subgraph-а |
| `THEGRAPH_HEALTH_QUERY` | GraphQL-запрос для health-check |
| `RPC_ETHEREUM_URL` | Ethereum JSON-RPC endpoint |
| `RPC_CHAIN_NAME` | Имя сети для диагностических details |
| `SUPERSET_DB_URI` | Metadata DB Superset |
| `SUPERSET_ANALYTICS_DB_URI` | Read-only подключение Superset к analytics |

Секреты и реальные ключи должны храниться только в `.env`. Файл `.env` игнорируется git-ом.

## 11. Запуск и эксплуатация

### Первый запуск

```powershell
Copy-Item .env.example .env
docker compose up --build -d
make run-etl
make bootstrap-superset
make verify-demo
```

### Повторный запуск после сохраненных volumes

Если схема была обновлена, а volume PostgreSQL уже существовал, примените DDL вручную:

```powershell
make apply-schema
make run-etl
make bootstrap-superset
make verify-demo
```

### Включение расписания

```powershell
make start-schedule
```

После этого Dagster daemon будет запускать `hourly_defillama_sync` каждый час.

### Проверка сервисов

```powershell
docker compose ps
```

Ожидается, что `postgres`, `dagster-code`, `dagster-webserver`, `dagster-daemon` и `superset` находятся в состоянии `running` или `healthy`.

## 12. Demo smoke-checks

`make verify-demo` проверяет:

| Проверка | Ожидаемый результат |
| --- | --- |
| `docker compose ps` | Основные сервисы подняты |
| `pytest` | Unit-тесты проходят внутри `dagster-code` |
| `stg.pools` | Таблица не пустая |
| `stg.yield_snapshots` | Таблица не пустая |
| `int.yield_snapshots_enriched` | Таблица не пустая |
| `mart.pool_latest` | Таблица не пустая |
| `mart.data_freshness` | Есть строки по источникам |
| Superset metadata | 1 dashboard, 12 charts, 12 dashboard_slices |

## 13. Идемпотентность и обработка ошибок

Проект рассчитан на повторные запуски:

| Участок | Механизм |
| --- | --- |
| Raw payload | Уникальность по `source_name`, `endpoint_name`, `payload_hash` |
| Staging справочники | `INSERT ... ON CONFLICT DO UPDATE` |
| Staging snapshot-ы | Upsert по `snapshot_ts`, `pool_id` |
| Intermediate и mart | `int` пересобирается по ограниченному окну истории, `mart` пересобирается из актуального `int`-слоя |
| Superset bootstrap | Удаление старых charts/dashboard проекта и создание свежих |
| The Graph/RPC ошибки | Запись warning-статуса вместо падения всего job |

Повторная обработка одного и того же пакета не создает дублей. Каждый новый запуск ETL добавляет новый временной срез в `stg.yield_snapshots`: так накапливается история.

## 14. Тестирование

Настройки проверок описаны в `pyproject.toml`. Те же Ruff, MyPy и Pytest запускаются в GitHub Actions на каждый push в `main` и pull request (`.github/workflows/ci.yml`).

```powershell
docker compose exec -T dagster-code python -m pytest
docker compose exec -T dagster-code python -m ruff check src tests
docker compose exec -T dagster-code python -m mypy src
```

Тесты покрывают:

| Файл | Что проверяет |
| --- | --- |
| `tests/test_normalization.py` | Нормализацию DeFiLlama payload-а и канонические идентификаторы |
| `tests/test_enrichment.py` | Quality, risk, health signals и opportunity score |
| `tests/test_supplementary_sources.py` | The Graph/RPC clients, parsing и warning-сценарии |
| `tests/test_yield_sources.py` | Клиенты Beefy, Lido и Morpho |

## 15. Ограничения текущей версии

| Ограничение | Причина |
| --- | --- |
| Ограниченный набор источников доходности | Приоритет текущей версии - стабильный end-to-end flow с DeFiLlama, Beefy, Lido и Morpho, а не максимальный охват API |
| The Graph используется как context health-check | Не требует сложной доменной модели subgraph-а и не ломает основной ETL |
| RPC делает только `eth_blockNumber` | Минимальный on-chain запрос снижает риск долгих и дорогих вызовов |
| Нет production-grade monitoring | Роль мониторинга выполняют Dagster UI и `mart.data_freshness` |
| Нет автоматического развертывания | CI проверяет код, а стек рассчитан на локальный запуск |
| Возможен двойной учет TVL | Одна позиция может прийти и из DeFiLlama, и из Beefy, Lido или Morpho; дедупликации между источниками нет |

## 16. Возможные расширения

Проект уже подготовлен к расширению без полной переработки архитектуры:

| Направление | Как расширять |
| --- | --- |
| Новые источники | Добавить client, Pydantic model, Dagster asset и запись freshness |
| On-chain enrichment | Добавить RPC calls или contract calls и отдельные stg/int таблицы |
| История доходностей | Настроить регулярный schedule и накопление snapshot-ов во времени |
| Alerting | Читать `mart.pool_health_signals` и `mart.data_freshness` |
| Интеграционные тесты | Проверять SQL-логику на реальном PostgreSQL в CI |
| Более строгая безопасность | Вынести секреты в secret manager, заменить demo-пароли |

## 17. Структура репозитория

| Путь | Описание |
| --- | --- |
| `Dockerfile` | Образ Dagster code location с dev-зависимостями |
| `docker-compose.yml` | Локальный стенд PostgreSQL, Dagster и Superset |
| `Makefile` | Команды запуска, ETL, bootstrap и smoke-check |
| `.env.example` | Шаблон переменных окружения |
| `conf/dagster` | Конфигурация Dagster home и workspace |
| `conf/superset` | Конфигурация Superset |
| `sql/init` | DDL для ролей, баз, схем, таблиц и grant-ов |
| `scripts/bootstrap_superset.py` | Автоматизация BI-слоя |
| `src/defi_yield_aggregator/clients` | HTTP, GraphQL и RPC клиенты |
| `src/defi_yield_aggregator/models` | Pydantic-модели доменных записей |
| `src/defi_yield_aggregator/transforms` | Чистые функции нормализации и enrichment |
| `src/defi_yield_aggregator/repository` | SQL-запись и пересборка витрин |
| `src/defi_yield_aggregator/assets` | Dagster assets |
| `tests` | Unit-тесты |
| `docs` | Документация и скриншоты |
| `.github/workflows` | CI: Ruff, MyPy, Pytest |
