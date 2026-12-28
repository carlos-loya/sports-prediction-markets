# CLAUDE.md

> **Paper trading only. Never enable live execution or place a real trade without the user's
> explicit approval, each time.** Earlier approval does not carry over.

## What this is
Probability models (Elo, Poisson, pace-adjusted, ensemble), backtesting and a Kafka/WebSocket
pipeline that compares them with Kalshi market prices. **The purpose now is learning and a resume
piece, not profit.** Market prices are a benchmark to learn from. Explain as you build.
Parts of the design in the README don't work yet (see Traps). Newer data work is in
`sports-data-pipeline`; how the two relate is undecided.

## Never without the user
- Set `paper_mode` to false (`config/settings.yaml`, `realtime/config.py`, or a settings overlay).
- Call order, cancel or portfolio endpoints of `AsyncKalshiClient` against Kalshi. The only base
  URL configured is production.
- Ask for, create, print or commit API keys. This repo is public; `.env` stays out of git.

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
- `uv sync --extra dev`; `uv run pytest`; `uv run ruff check src/ tests/`
- `make init-db`, `make scan-edges`, `make backtest`
- `make kafka-up` (Docker), then `make run-rt` (paper mode; not on Windows, see below)
- `make download-becker` fetches about 36 GB; ask first. Then `make becker-backtest`.
- No CI. On Windows 2 of 258 tests fail on `main` (2026-12-28): a path separator in
  `test_becker_views` and timer resolution in `test_needs_refresh`.

## How it deploys
It doesn't: nothing here is deployed.

## Traps
Read from the code on 2026-12-28. Fix these with tests before trusting any result; none of them
is a reason to try the live path.

- **The safety parts are not connected.** `app.py` does not use `KillSwitch`, the risk manager,
  VPIN or the market maker, and never calls `handle_fill`, so
  positions and daily P&L stay at zero and the limits in `OrderManager` do little.
- `OrderManager(...)` defaults to `paper_mode=False`. Always pass it.
- `place_order` sends the price as `yes_price` even for a "no" order.
- `edge_to_order_request` divides dollars by a price in cents: sizes are 100 times too small.
- The REST client sends a Bearer header only, unlike the signed WebSocket login.
- `model_loader.py` rates NFL, MLB, NHL and MMA markets with the basketball setup.
- `make run-rt` fails on Windows: `loop.add_signal_handler` is Unix only.
- `make airflow-up` will not work as written: the Dockerfile omits the `airflow` extra.
- The soccer data comes from FBref, which blocks scripts. Don't work around the block;
  `sports-data-pipeline` has other sources.
- Style: ruff, line length 100, type hints; `datetime.now(UTC)` (older code uses `utcnow()`).
