.PHONY: up down logs lint test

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
