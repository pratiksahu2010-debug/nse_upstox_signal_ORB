# Four-engine NSE F&O signal system — Option A

## Safety and compatibility

- Signal-only. No order placement, modification, or cancellation code is added.
- FOUR_ENGINE_ENABLED=0 by default. Enable only after reviewing the branch and validating the setup.
- PAPER_MODE=1 by default. The engine is not an execution system even if this flag is changed.
- The existing Normal and Morning engines remain separate. This package is an independent runner.
- The configured universe is the existing 150 instruments (144 stocks and six indices). No symbol list or instrument-master resolver file is changed.
- All WebSocket implementation files are unchanged. The new feed adapter only reads Engine.market_stream.quote().

## Important Option A feed limitation

The existing Upstox stream keeps the latest quote per instrument in a cache. The adapter polls that cache every 250 ms and de-duplicates by exchange timestamp. If multiple exchange updates arrive between polls, the cache may overwrite intermediate updates before the adapter reads them.

Therefore:
- This implementation does not guarantee every-tick evaluation.
- A stop/target can be crossed and reversed between cache reads without being observed.
- Three-second condition persistence is measured from repeated observations of the latest cached quote, not from a complete record of every exchange tick.
- every_tick_guaranteed is exposed as false in adapter diagnostics.
- Do not interpret this as broker-grade stop monitoring or as a substitute for order-side risk controls.

A future queue/callback change to the WebSocket would be a separate, explicitly approved Option B change. It is not part of this branch.

## Engines

All four engines evaluate CALL and PUT independently against a shared context.

1. ORB — 09:30–10:30; 09:15–09:30 opening range; skip ranges wider than 3.5 ATR.
2. VWAP Pullback — 10:00–14:30; trend extension, pullback near VWAP, breakout trigger within the recent two-candle window, RVOL and stop-width checks.
3. PDH/PDL Break — 09:30–14:45; break of the previous-day high/low subject to the opening and last-closed-candle conditions.
4. Gap and Go — 09:20–10:00; stock/index gap ranges, first-candle direction, and hold beyond previous close.

Same-time priority: Gap and Go, ORB, PDH/PDL, VWAP Pullback.

Thresholds are copied as untested starting values from the supplied master prompt. They are not represented as profitable or backtest-validated.

## Data and indicators

- Five-minute bars are bucketed from 09:15 IST using exchange timestamps.
- Candle volume uses changes in the stream's cumulative day volume.
- Historical warm-up reuses the existing Upstox historical-candle client and the existing engine warm-up cache.
- Indicators are limited to session VWAP, 14-period Wilder ATR, ten-session same-slot RVOL, and PDH/PDL/previous close.
- Missing warm-up, stale quotes, incomplete candles, and missing NIFTY context for stock filters cause a symbol/setup to be skipped.
- On disconnect or detected gaps, affected buckets are marked incomplete and REST backfill is requested before those candles can be used.

## Risk, exits, options, and persistence

- One active signal per symbol.
- One signal per engine/symbol/direction per day.
- Same-direction cooldown: 30 minutes after exit.
- Stop issuing new signals after four stop-losses in a day.
- Reject underlying quotes older than five seconds.
- ATR and levels are frozen at entry. T1 books 50%; the remaining quantity is trailed from the best observed underlying price. Force-exit time is 15:15 IST.
- Option selection tries ATM and one-strike ITM at the nearest valid expiry, requiring a fresh quote and the configured bid/ask spread ceiling.
- State is stored in the existing Neon/PostgreSQL store, not local disk.
- Telegram sends run on a separate worker. Notification IDs are persisted; ambiguous/failed sends are not automatically retried to avoid duplicate alerts.

Price accounting: the setup, stop, targets, and exit tracking are based on the underlying price. The option premium is captured at selection/alert time only. This implementation does not model option-premium P&L, Greeks, IV changes, or option execution slippage.

Index strike-selection dependency: index strategy price, VWAP, volume, ATR and levels use the current-month futures instrument. The instrument universe currently supplies that futures key but not a separate index-spot key. The runner therefore requires an injected `spot_price_provider(symbol, now)` for index ATM/ITM strike selection. It must return a timestamped mapping such as `{"ltp": 25000.0, "exchange_ts_ms": 1796900000000}`; the quote must be no older than five seconds. Index option alerts are skipped if the provider is absent, stale or invalid; the runner never substitutes the futures price. Stock strike selection uses the cash-equity context price. Do not add spot subscriptions or change protected universe/WebSocket files without explicit approval.

## Enablement and monitoring

Keep disabled until the branch is reviewed and tested. To opt in on a test deployment, set:

FOUR_ENGINE_ENABLED=1
PAPER_MODE=1

Optional per-engine switches:
- FOUR_ENGINE_GAP_GO_ENABLED=0
- FOUR_ENGINE_ORB_ENABLED=0
- FOUR_ENGINE_PDH_PDL_ENABLED=0
- FOUR_ENGINE_VWAP_PULLBACK_ENABLED=0

Use the existing authenticated /status endpoint to inspect the four_engine object. It reports enablement, paper mode, feed adapter diagnostics, warm-up readiness, active signals, rejections, and explicitly reports that every-tick evaluation is not guaranteed. Telegram /signals includes Normal recent signals and four-engine signals for today when the runner is enabled. Existing /pause and /resume commands pause/resume new entries via the shared engine pause state; active signal monitoring continues.

## Validation status and remaining work

The added unit tests cover core candle construction, cumulative volume, stale quote handling, ATR/RVOL/levels, strategy directions, persistence, risk limits, option selection, and notification de-duplication. They still need to be executed in a Python 3.11 environment with the repository's full dependency set.

Not certified in this environment:
- Live Upstox market-feed connectivity or field completeness.
- Live Telegram delivery.
- Current-month futures mapping for every index expiry boundary.
- A full historical replay run with genuine tick files and verified broker warm-up data.
- Walk-forward threshold validation and paper-trading performance.

The replay engine and chronological out-of-sample split are implemented as code, but no performance report has been produced. No profitability claim should be made.

## Phase 4 replay and backtest interface

The branch now includes `app/four_engine/backtest.py`. It accepts a normalized
CSV of genuine exchange ticks with these columns:

- `instrument_key`
- `exchange_ts_ms` (exchange timestamp in epoch milliseconds)
- `ltp`
- `cumulative_volume` (optional)

Example multi-session in-sample/out-of-sample use. The input tick file must
already be globally ordered by exchange timestamp and contain genuine exchange
observations. The historical OHLCV frames must cover all warm-up dates and must
come from the broker's historical candle endpoint. Supply the official NSE
trading-day calendar to `ReplayContextBuilder.from_frames(...,
trading_day_check=is_nse_trading_day)`; the default weekday-only fallback does
not know exchange holidays and is explicitly flagged in replay metadata.

```python
from app.four_engine.backtest import (
    ReplayContextBuilder, TickReplay, chronological_session_split, load_tick_csv,
)

ticks = load_tick_csv("exchange_ticks.csv")
in_sample, out_of_sample, split = chronological_session_split(
    ticks, out_of_sample_sessions=3,
    trading_day_check=is_nse_trading_day,
)

# Run the in-sample dates first. Any threshold research must be confined here.
train_context = ReplayContextBuilder.from_frames(universe, historical_frames)
train_replay = TickReplay(
    context_factory=train_context,
    round_trip_cost_bps=YOUR_COST_ASSUMPTION,
    round_trip_slippage_bps=YOUR_SLIPPAGE_ASSUMPTION,
    source_label="in_sample_exchange_ticks",
)
train_result = train_replay.run(in_sample)
train_result.write_trades_csv("in-sample-trades.csv")
train_result.write_engine_report_csv("in-sample-engine-report.csv")

# Use a fresh replay/context builder for untouched dates; do not tune on them.
test_context = ReplayContextBuilder.from_frames(universe, historical_frames)
test_replay = TickReplay(
    context_factory=test_context,
    round_trip_cost_bps=YOUR_COST_ASSUMPTION,
    round_trip_slippage_bps=YOUR_SLIPPAGE_ASSUMPTION,
    source_label="out_of_sample_exchange_ticks",
)
test_result = test_replay.run(out_of_sample)
test_result.write_trades_csv("out-of-sample-trades.csv")
test_result.write_report_csv("out-of-sample-symbol-report.csv")
test_result.write_engine_report_csv("out-of-sample-engine-report.csv")

print(split)
print(test_result.metadata)
print(test_context.diagnostics())  # includes calendar_validation
```

ReplayContextBuilder.from_frames uses the existing CandleBuilder and
ContextFactory with per-session warm-up records. It calculates each day's
previous-day levels and same-slot RVOL baseline from data strictly before that
day. A static ReplayContextBuilder(universe, warmups) is for one session only;
entry evaluation remains fail-closed for every tick on later sessions unless a
date-aware provider is supplied. The builder bounds its in-memory candle
history to a recent warm-up window and exposes skipped/warm-up diagnostics. Active exits continue to be monitored even if an entry context is
unavailable. The replay then calls the same `FourEngineEvaluator`, strategy
modules, risk book and `ExitManager` used by the live runner. Positions still
open at the end of the file are marked at their last observed underlying price
and counted separately as `marked_to_market_trades`, not disguised as completed
stop/target exits. Win rate and profit factor use completed exits only; average R,
drawdown and total net points also show the end-of-file marks separately. It rejects
duplicate and out-of-order ticks, records partial exits, and reports each
engine/symbol/index-or-stock/CALL-or-PUT group, plus engine/side aggregate with trades, win rate, profit
factor, average R and max drawdown. Costs and slippage are configurable
round-trip basis-point assumptions on the underlying; they are not a precise
brokerage/tax contract-note calculation. Option premium behaviour remains
excluded and is labelled in result metadata.

`conservative_bar_exit()` is provided for any OHLC-bar adapter: if a bar
touches both stop and target, it resolves the outcome as stop first, as required
by the master prompt. This helper does not convert 1-minute bars into tick
history and must not be presented as a tick replay.

**Data limitation:** the existing project exposes historical candles and the
live Option A latest-quote cache, but no verified historical exchange-tick
archive. The replay/context-loader code is now present; it has not yet been
validated against a real broker-exported tick tape, and no historical
performance report has been produced. The live cache must not be exported
as though it were a complete tick tape. Before publishing performance results,
supply genuine ordered tick files, implement/verify the context factory against
the broker's actual historical data, configure realistic brokerage/tax and
slippage assumptions, and run untouched dates as the out-of-sample set.
