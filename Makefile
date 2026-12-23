.PHONY: install dev lint format typecheck test test-unit test-integration run worker migrate seed demo-race eval up down clean

PYTHON ?= python
PIP ?= pip

install:
	$(PIP) install -e .

dev:
	$(PIP) install -e ".[dev]"

lint:
	ruff check src tests scripts

format:
	ruff check --fix src tests scripts
	ruff format src tests scripts

typecheck:
	mypy src

test: test-unit

test-unit:
	pytest tests/unit

test-integration:
	# Requires a running YugabyteDB/Postgres (see docker-compose.yml)
	pytest tests/integration

run:
	$(PYTHON) -m meko_tx.main

worker:
	$(PYTHON) -m meko_tx.services.outbox_worker

migrate:
	$(PYTHON) -m meko_tx.db.migrate

seed:
	$(PYTHON) scripts/seed_demo.py

demo-race:
	$(PYTHON) scripts/simulate_race.py

eval:
	# Requires a running YugabyteDB/Postgres and project deps installed.
	$(PYTHON) eval/run_eval.py --race-iterations 50

up:
	docker compose up --build -d

down:
	docker compose down

clean:
	rm -rf .pytest_cache .ruff_cache .mypy_cache htmlcov .coverage dist build src/*.egg-info
