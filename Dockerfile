FROM python:3.11-slim-bookworm

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1 \
    DAGSTER_HOME=/opt/dagster/dagster_home

WORKDIR /app

COPY pyproject.toml README.md ./
COPY src ./src
COPY tests ./tests
COPY conf ./conf

RUN pip install --upgrade pip setuptools wheel \
    && pip install ".[dev]"

RUN mkdir -p /opt/dagster/dagster_home /opt/dagster/logs \
    && cp /app/conf/dagster/dagster.yaml /opt/dagster/dagster_home/dagster.yaml

CMD ["dagster", "api", "grpc", "-h", "0.0.0.0", "-p", "4000", "-m", "defi_yield_aggregator.definitions"]
