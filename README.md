# Sports Prediction Markets

A learning project: estimate the probability of a sports result, compare it with the price on the
Kalshi prediction market, and push a would-be trade through sizing and risk checks. **It only
paper trades.** It has no code that can place a real order, nothing in it has been verified against
Kalshi with a real account, and it has no record of making money. The point is to learn how such a
system is put together and how it fails. Market prices are a benchmark, not an income.

## Try it

Needs [uv](https://docs.astral.sh/uv/). No account, network data, Kafka or database.

```bash
uv sync --extra dev
uv run python scripts/demo_paper.py   # invented prices and probabilities
uv run pytest
```

The demo sizes an order, fills it in simulation, refuses a second order on the same market, books
a loss at settlement and lets the daily loss limit stop further trading.

## What works

281 tests, run on Linux and Windows in CI. They use fakes; none talks to an outside service.

- **One order path.** Every order goes through `OrderManager`: kill switch, fresh quote, one
  entry per market, position limit (contracts), exposure limit (dollars), daily loss limit.
- **Fails closed.** No order if a check raises, the quote is missing, one-sided or older than 30
  seconds, or a team has no rating. An order with an unknown outcome (timeout, dropped
  connection) is not retried: it stops all trading until restart.
- **Simulated fills.** Immediate-or-cancel at the best ask, limited to the size quoted there,
  with an estimated taker fee. Fills and settlements update positions and profit and loss.
- **Sizing.** Fractional Kelly on the price actually payable for YES or NO, fee included.
- **Kalshi formats.** The order body, request signing, ticker and settlement messages follow
  Kalshi's public docs as read on 2026-12-28, and are tested against examples of them only.
- **Real-time app.** `app.py` connects these through Kafka. A test runs it with in-memory
  stand-ins for Kafka and Kalshi, including Ctrl+C.
- **Models.** Elo and Poisson have unit tests of the arithmetic. Pace-adjusted, logistic,
  player-prop and ensemble classes exist untested. None has been shown to beat the market.

## What does not work yet

- **No real signals.** Elo ratings come only from an old Airflow DAG whose soccer source,
  FBref, blocks scripts, so the real-time app finds no rated teams and orders nothing.
- **Matching a market to a team is unchecked.** It assumes the first team named in the title is
  what "yes" means. That has not been verified against real Kalshi titles or series tickers.
- **Batch edge scan** (`scripts/scan_edges.py`) has no model connected and finds nothing.
- **Backtests** are not evidence of anything. `scripts/backtest.py` has no resolved signals to
  read. `scripts/run_becker_backtest.py` (needs a ~36 GB download) uses unrated teams, treats
  each trade price as both bid and ask, and has not been run on the full data.
- **Built but not connected:** market maker, VPIN, Bayesian updater, spread monitor.
- **Data extraction:** the FBref extractor cannot work; the Kalshi extractor and DAGs have not
  been updated to the current API and are not run anywhere. There is no Airflow setup here.

## Not production grade

- No live gateway, and no reconciliation of positions or balance with the exchange.
- Positions, the daily loss and the kill switch are held in memory: a restart forgets them.
- Entry only: no selling or cancelling. Positions are held to settlement.
- Fills assume no queue, latency or market impact. Some Kalshi series charge other fees, whole
  contracts only are used, and RSA keys only (not Ed25519).
- The rejected-signal log is best effort, and `orders` and `risk` topics are unused.

## Next steps

1. Take ratings and results from [sports-data-pipeline](https://github.com/carlos-loya/sports-data-pipeline)
   in place of FBref.
2. Score a model against market prices (Brier score) on settled games before trusting an edge.
3. Verify market titles and tickers against public Kalshi market data.
4. Persist the paper ledger.

## Running the real-time app (paper)

```bash
docker compose up -d                      # Kafka, reachable from this PC only
uv run python scripts/init_duckdb.py
uv run python scripts/run_realtime.py     # Ctrl+C to stop
```

It asks Kalshi for its market list; live prices need API credentials (`.env.example`). It has
not been run against a real Kafka broker since these changes.

## Layout

`src/sports_pipeline/`: `realtime/` (the app: `execution/`, `risk/`, `processors/`, `sizing/`,
`websocket/`), `analytics/` (models), `backtesting/`, `edge_detection/`, `extractors/`,
`transformers/`, `loaders/`. Settings are in `config/settings.yaml`.

[How the real-time path works](docs/realtime.md). The other files in `docs/` are older design
notes and are partly out of date.
