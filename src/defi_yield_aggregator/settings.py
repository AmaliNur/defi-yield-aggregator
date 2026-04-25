"""Централизованные настройки приложения.

Конфигурация проекта хранится в явном и типизированном виде. Это упрощает
сопровождение ETL-слоя, облегчает проверку конфигурации и снижает риск ошибок
при дальнейшем развитии проекта.
"""

from __future__ import annotations

from functools import lru_cache

from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict

DEFAULT_THEGRAPH_SUBGRAPH_ID = "5zvR82QoaXYFyDEKLZ9t6v9adgnptxYpKpSbxtgVENFV"
DEFAULT_THEGRAPH_HEALTH_QUERY = """
{
  _meta {
    block {
      number
      hash
      timestamp
    }
    deployment
  }
  factory(id: "0x1f98431c8ad98523631ae4a59f267346ea31f984") {
    id
    poolCount
    txCount
    totalVolumeUSD
    totalValueLockedUSD
  }
}
""".strip()


class Settings(BaseSettings):
    """Параметры запуска, загружаемые из переменных окружения."""

    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        case_sensitive=False,
        extra="ignore",
    )

    environment: str = Field(default="local")
    analytics_db_url: str = Field(
        default="postgresql+psycopg://analytics:analytics@postgres:5432/analytics"
    )

    dagster_postgres_url: str = Field(default="postgresql://dagster:dagster@postgres:5432/dagster")

    defillama_base_url: str = Field(default="https://yields.llama.fi")
    defillama_pools_path: str = Field(default="/pools")
    http_timeout_seconds: int = Field(default=30, ge=5, le=120)
    http_max_retries: int = Field(default=3, ge=0, le=10)

    thegraph_graphql_url: str | None = Field(default=None)
    thegraph_gateway_url: str = Field(default="https://gateway.thegraph.com/api")
    thegraph_api_key: str | None = Field(default=None)
    thegraph_subgraph_id: str | None = Field(default=DEFAULT_THEGRAPH_SUBGRAPH_ID)
    thegraph_health_query: str = Field(default=DEFAULT_THEGRAPH_HEALTH_QUERY)

    rpc_ethereum_url: str | None = Field(default="https://ethereum-rpc.publicnode.com")
    rpc_chain_name: str = Field(default="ethereum")

    snapshot_freshness_threshold_minutes: int = Field(default=90, ge=1, le=1440)


@lru_cache(maxsize=1)
def get_settings() -> Settings:
    """Вернуть закэшированный объект настроек приложения."""

    return Settings()
