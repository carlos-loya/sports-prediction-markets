# Real-time path (paper trading)

```
Kalshi WebSocket ── kalshi.ticks ──> quote + EdgeProcessor ── edges ──> OrderManager ──> PaperGateway
               └─── kalshi.lifecycle ───────────────────────────────> OrderManager (settlement)
```

`realtime/app.py` is one process. Market discovery runs every 5 minutes over the configured
series. Other consumers log every evaluation to DuckDB and can send Telegram alerts.

## From tick to order

1. `OrderManager.update_quote` stores the best bid and ask, and marks open positions.
2. `EdgeProcessor` rejects the tick without a fresh model or two-sided quote, or with a mid price
   outside 0.30 to 0.70. YES is priced at the ask; NO at 1 minus the YES bid.
3. Edge = probability minus price. It must beat the fee (`0.07 x p x (1 - p)`) plus 1 cent of
   slippage by 0.03.
4. Size = fractional Kelly x bankroll / (price + fee), rounded down, at most 100 contracts.

## Checks before an order

All must pass, and any exception means no order.

| Check | Default |
|---|---|
| Kill switch not tripped | |
| Two-sided quote, not older than | 30 s |
| Market not already tried or held | one entry each |
| Contracts per market | 100 |
| Dollars at risk, all markets | $5,000 |
| Day's loss (realized today plus open positions at the bid) | $500 |

## Kill switch

It stays tripped until restart. It trips on: the daily or emergency ($1,000) loss limit, an
order with unknown outcome, a fill that cannot be booked or exceeds the order, a settlement that
is neither yes nor no, a crashed task, or 5 rejections or errors. A dropped WebSocket does not
trip it: quotes are discarded, so nothing trades until new ones arrive.

## Why there is no live mode

`PaperGateway` is the only gateway, and `AsyncKalshiClient` has GET requests only. No setting or
environment variable changes that, and unknown settings are errors. A live gateway would be new
code, and would need position reconciliation, persistent state and handling of
[unknown order outcomes](https://docs.kalshi.com/getting_started/order_errors) first.
`execution/kalshi_payload.py` shows the request body such a gateway would send.
