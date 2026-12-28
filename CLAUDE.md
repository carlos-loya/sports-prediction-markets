# CLAUDE.md

> **Paper trading only. Never enable live execution or place a real trade without the user's
> explicit approval, each time.** Earlier approval does not carry over.

## What this is
Probability models (Elo, Poisson, pace-adjusted, ensemble), backtesting and a Kafka/WebSocket
pipeline that compares them with Kalshi market prices. **The purpose now is learning and a resume
piece, not profit.** Market prices are a benchmark to learn from. Explain as you build.
The README says what works and what doesn't. Newer data work is in `sports-data-pipeline`.

## Never without the user
- Add a gateway that sends orders, or any non-GET call to Kalshi. None exists on purpose.
- Ask for, create, print or commit API keys. This repo is public; `.env` stays out of git.
- Run the app with real Kalshi credentials.

## Where things live (`src/sports_pipeline/`)
| Path | What |
|---|---|
| `extractors/`, `transformers/`, `loaders/` | FBref, NBA and Kalshi data into Parquet and DuckDB |
| `analytics/`, `edge_detection/`, `backtesting/` | Models, batch edge scan, backtests |
| `realtime/` | `app.py` wires it; `execution/` places orders; `risk/`, `processors/`, `sizing/` |

Also `config/`, `dags/`, `scripts/`, `tests/`. Detail: [architecture](docs/architecture.md),
[models](docs/models.md), [real-time](docs/realtime.md), [backtesting](docs/backtesting.md),
[configuration](docs/configuration.md), [development](docs/development.md).

## Run and test
- `uv sync --extra dev`; `uv run pytest`; `uv run ruff check src tests`
- `uv run python scripts/demo_paper.py`: the order path, offline, with invented numbers
- `docker compose up -d` (Kafka), then `uv run python scripts/run_realtime.py`
- `make download-becker` fetches about 36 GB; ask first.
- CI runs lint, tests and the demo on Linux and Windows.

## How it deploys
It doesn't: nothing here is deployed.

## Traps
- Every order goes through `OrderManager`; don't add a second path around its checks.
- Fail closed: unknown, stale or erroring state means no order, and unknown outcomes are not
  retried. Keep tests in `test_money_path.py` for any change there.
- Prices are cents for the side bought in orders and fills, dollars in ticks and edges. Counts
  are whole contracts. NO is bought by selling YES (`execution/kalshi_payload.py`).
- Kalshi's API changes often: check docs.kalshi.com before touching formats.
- Unrated teams must produce no probability. A default rating looks like an edge.
- The soccer data comes from FBref, which blocks scripts. Don't work around the block;
  `sports-data-pipeline` has other sources.
- Style: ruff, line length 100, type hints; `datetime.now(UTC)`.
