# Telegram signal charts

The production scanner attaches the latest 60 completed 5-minute OHLCV bars to each in-memory signal. The chart renderer creates a PNG using only the Python standard library and the already-loaded pandas frame; it does not make extra market-data requests or persist candle snapshots in Neon.

Each Telegram chart photo includes:
- 5-minute candlesticks and volume bars
- EMA 9, EMA 21 and VWAP overlays when present in the frame
- Entry, stop-loss, target 1 and target 2 horizontal levels
- The existing signal caption and feedback controls

If chart rendering or Telegram photo delivery fails, the normal text signal is sent instead. This keeps chart generation optional to signal delivery and does not alter entry rules, option selection, scanning or order execution.

## Upstox shortcut limitation

The inline button opens the official Upstox Pro web entry point and names the exact symbol/index to search. Upstox's public documentation currently does not specify a supported mobile deep-link URL for opening an arbitrary selected instrument in the purple app. The implementation deliberately avoids inventing an app URI or query parameter. A verified Upstox deep-link can replace this generic entry point later without changing chart generation.
