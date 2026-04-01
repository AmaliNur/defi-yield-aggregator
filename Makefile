.PHONY: up down logs lint test bootstrap-superset

up:
	docker compose up --build -d

down:
	docker compose down

logs:
	docker compose logs -f --tail=200

lint:
	ruff check src tests

test:
	pytest

bootstrap-superset:
	docker compose --profile bootstrap run --rm superset-bootstrap
