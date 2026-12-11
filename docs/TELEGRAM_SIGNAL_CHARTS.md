# Telegram signal charts

The production scanner attaches the latest 60 completed 5-minute OHLCV bars to each in-memory signal. The chart renderer creates a PNG using only the Python standard library and the already-loaded pandas frame; it does not make extra market-data requests or persist candle snapshots in Neon.

Each Telegram chart photo includes:
- 5-minute candlesticks and volume bars
- EMA 9, EMA 21 and VWAP overlays when present in the frame
- Entry, stop-loss, target 1 and target 2 horizontal levels
- The existing signal caption and feedback controls

If chart rendering or Telegram photo delivery fails, the normal text signal is sent instead. This keeps chart generation optional to signal delivery and does not alter entry rules, option selection, scanning or order execution.

## Upstox symbol search

The chart caption (and text fallback) explicitly tells the user which underlying symbol to search in the purple Upstox app, for example **Search in Upstox app: RELIANCE (stock)** or **Search in Upstox app: NIFTY (index)**. No Pro Web login link or unsupported mobile deep-link is included. The existing Good/Bad/Late/Fake/Skip feedback controls remain.
