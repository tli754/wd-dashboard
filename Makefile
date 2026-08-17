.PHONY: install pipeline test lint format migrate docker-build docker-run

install:
	python3 -m venv .venv
	.venv/bin/pip install --upgrade pip
	.venv/bin/pip install -e ".[dev]"

pipeline:
	python scripts/run_sample_pipeline.py

test:
	pytest

lint:
	ruff check .

format:
	black .

migrate:
	schemachange deploy

docker-build:
	docker compose build

docker-run:
	docker compose run --rm pipeline
