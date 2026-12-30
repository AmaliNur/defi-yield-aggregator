# DeFi Yield Aggregator

[![CI](https://github.com/AmaliNur/defi-yield-aggregator/actions/workflows/ci.yml/badge.svg)](https://github.com/AmaliNur/defi-yield-aggregator/actions/workflows/ci.yml)
![Python](https://img.shields.io/badge/Python-3.11-3776AB?logo=python&logoColor=white)
![Dagster](https://img.shields.io/badge/Dagster-1.9-654FF0)
![PostgreSQL](https://img.shields.io/badge/PostgreSQL-15-4169E1?logo=postgresql&logoColor=white)
![Superset](https://img.shields.io/badge/Apache%20Superset-4.1-20A6C9)
[![License: MIT](https://img.shields.io/badge/License-MIT-green.svg)](LICENSE)

[English](README.md) | **Русский**

Платформа данных полного цикла: собирает доходность DeFi-пулов из нескольких публичных API, приводит её к единой модели в PostgreSQL, оценивает качество данных и риск каждого пула и показывает результат в готовом дашборде Superset. Весь стек запускается локально через Docker Compose.

![Дашборд Superset: лучшие возможности](docs/screenshots/superset-opportunities.png)

## Зачем

Данные о доходности в DeFi разбросаны по сотням протоколов, а исходные цифры часто вводят в заблуждение: некоторые пулы показывают APY 999 999% и выше при нулевой ликвидности. Проект сводит источники в одну модель и отвечает на три вопроса:

- Где есть доходность, в разрезе протоколов и сетей?
- Каким цифрам можно верить, а где выбросы, низкая ликвидность или неполные данные?
- Какие пулы выглядят лучше всего, если учесть доходность, ликвидность, стабильность и риск вместе?

Один запуск пайплайна 30 декабря 2026 года:

| Пулы | Протоколы | Сети | Dagster assets | Время |
| ---: | ---: | ---: | ---: | ---: |
| 20 991 | 536 | 105 | 26 | 37 с |

## Архитектура

```mermaid
flowchart LR
    subgraph Sources["Источники"]
        A[DeFiLlama]
        B[Beefy]
        C[Lido]
        D[Morpho GraphQL]
        E[The Graph]
        F[Ethereum RPC]
    end
    subgraph Dagster["Dagster: ежечасный job"]
        G[Загрузка и валидация]
        H[Нормализация]
        I[Обогащение и скоринг]
    end
    subgraph PG["PostgreSQL"]
        R[(raw)] --> S[(stg)] --> N[(int)] --> M[(mart)]
        Q[(mart.data_freshness)]
    end
    A & B & C & D --> G --> R
    G --> H --> S
    I --> N
    E & F -. проверка доступности .-> Q
    M -->|роль только на чтение| Z[Дашборд Superset]
```

| Слой | Содержимое |
| --- | --- |
| `raw` | Исходные ответы API с хешем и ID запуска, для трассируемости |
| `stg` | Нормализованные протоколы, сети, пулы и срезы доходности |
| `int` | Срезы со скользящими метриками, оценкой качества и уровнем риска |
| `mart` | Витрины для BI: текущее состояние пулов, доходность по дням, сигналы, рейтинг, свежесть источников |

![Граф assets в Dagster](docs/screenshots/dagster-asset-graph.png)

## Инженерные решения

- **Идемпотентная загрузка.** Исходные ответы дедуплицируются по хешу, в staging используется upsert, ID пулов детерминированы. Повторная обработка пакета не создаёт дублей, а каждый новый запуск добавляет один срез по каждому пулу.
- **Сбой дополнительного источника не роняет пайплайн.** Если недоступны Beefy, Lido, Morpho, The Graph или RPC, запуск продолжается, а проблема записывается в `mart.data_freshness`. Обязательный источник только один: DeFiLlama.
- **Тяжёлые расчёты остаются в базе.** Скользящие средние, изменения и волатильность считаются оконными функциями SQL за ограниченный период, поэтому Python не загружает в память всю историю.
- **Единый контракт для источников.** Каждый клиент приводит свой API к общей модели `ExtractBatch`, так что новый источник не требует менять обогащение и дашборд.
- **Минимальные права для BI.** Superset подключается к базе под ролью, которая может только читать.
- **Дашборд как код.** Одна команда создаёт через REST API подключение, датасеты, 12 графиков и сам дашборд.
- **Проверки на каждый push.** Ruff, MyPy и Pytest запускаются в GitHub Actions.

## Скоринг

**Оценка качества (0–100).** Каждый срез начинает со 100 баллов и теряет их за проблемы в данных:

| Проблема | Штраф |
| --- | ---: |
| TVL отсутствует или не больше нуля | −45 |
| APY отсутствует | −30 |
| APY выше 100% | −25 |
| APY изменилась более чем на 15 пунктов с прошлого среза | −15 |
| Волатильность APY за 7 дней выше 10 | −10 |
| TVL меньше $10 000 | −10 |

По тем же правилам определяется уровень риска: `low`, `medium` или `high`.

**Оценка привлекательности (0–100).** Складывается из APY (до 35 баллов, после 15% APY вклад не растёт), качества (30), ликвидности (15) и стабильности (10), плюс 5 баллов для стейблкоин-пулов, минус штрафы за риск и резкие изменения APY. Затем пулы делятся на группы: `core` (от 75), `promising` (от 55), `speculative` (от 35) и `watchlist`.

Это прозрачная эвристика для изучения данных, а не инвестиционная рекомендация.

## Дашборд

**Yield Overview:** число пулов, общий TVL и средняя APY по сетям. При расчёте среднего APY каждого пула ограничена 100%, чтобы несколько аномальных пулов не искажали картину.

![Вкладка Yield Overview](docs/screenshots/superset-yield-overview.png)

**Protocol Comparison:** доходность, качество и число рискованных пулов по протоколам и сетям.

![Вкладка Protocol Comparison](docs/screenshots/superset-protocol-comparison.png)

**Risk & Quality:** сигналы состояния, оценки качества и уровни риска.

![Вкладка Risk & Quality](docs/screenshots/superset-risk-quality.png)

Скриншоты сняты на чистой установке после одного запуска. Графики динамики заполняются по мере накопления ежечасных срезов.

## Быстрый старт

Нужны Docker с Compose и GNU Make. API-ключи не требуются.

```bash
git clone https://github.com/AmaliNur/defi-yield-aggregator.git
cd defi-yield-aggregator
cp .env.example .env           # PowerShell: Copy-Item .env.example .env

make up                        # собрать и запустить стек
make run-etl                   # загрузить данные и построить витрины
make bootstrap-superset        # создать дашборд
make verify-demo               # проверить сервисы, тесты, число строк и дашборд
```

| Сервис | Адрес | Логин по умолчанию |
| --- | --- | --- |
| Superset | http://localhost:8088 | `admin` / `admin` |
| Dagster | http://localhost:3000 | не нужен |
| PostgreSQL | `localhost:55432` | `postgres` / `postgres` |

Эти пароли только для локального запуска. Прежде чем открывать доступ к стеку извне, смените их в `.env` и `docker-compose.yml`.

Чтобы загружать данные каждый час, выполните `make start-schedule`. Чтобы включить необязательную проверку The Graph, добавьте `THEGRAPH_API_KEY` в `.env`. После обновления уже установленной версии выполните `make apply-schema`.

![Успешный запуск в Dagster](docs/screenshots/dagster-run.png)

## Разработка

```bash
docker compose exec -T dagster-code python -m pytest
docker compose exec -T dagster-code python -m ruff check src tests
docker compose exec -T dagster-code python -m mypy src
```

```text
src/defi_yield_aggregator/
  assets/        Dagster assets
  clients/       Клиенты API, GraphQL и RPC
  models/        Pydantic-модели
  transforms/    Нормализация и скоринг
  repository/    Запись в SQL и пересборка витрин
sql/init/        Роли и схема базы
scripts/         Настройка Superset и отчётный запрос
conf/            Конфигурация Dagster и Superset
tests/           Unit-тесты
```

Модель данных, все assets, настройки и эксплуатация описаны в [технической документации](docs/technical_documentation.md).

## Ограничения и планы

- Общий TVL складывается по всем источникам. Одна позиция может быть учтена дважды, например если о ней сообщают и DeFiLlama, и Beefy. Дедупликация между источниками — следующий шаг в развитии модели.
- Обогащённый слой и витрины по умолчанию охватывают последние 8 дней (`ENRICHMENT_LOOKBACK_DAYS`). Более старые срезы остаются в `stg`.
- Правила качества реализованы в SQL для пайплайна и на Python для unit-тестов. Интеграционный тест на PostgreSQL гарантировал бы, что они не разойдутся.
- Мониторинг ограничен интерфейсом Dagster и таблицей свежести. Оповещений пока нет.

## Лицензия

[MIT](LICENSE)
