.PHONY: install install-dev test lint format check init-db scan-edges backtest kafka-up kafka-down demo run-rt download-becker becker-backtest

install:
	uv sync

install-dev:
	uv sync --extra dev

test:
	uv run pytest

test-cov:
	uv run pytest --cov=src/sports_pipeline --cov-report=html

lint:
	uv run ruff check src/ tests/

format:
	uv run ruff format src/ tests/

check: lint test

init-db:
	uv run python scripts/init_duckdb.py

scan-edges:
	uv run python scripts/scan_edges.py

backtest:
	uv run python scripts/backtest.py

kafka-up:
	docker compose up -d kafka kafka-ui

kafka-down:
	docker compose down

demo:
	uv run python scripts/demo_paper.py

run-rt:
	uv run python scripts/run_realtime.py

download-becker:
	uv run python scripts/download_becker.py

becker-backtest:
	uv run python scripts/run_becker_backtest.py
