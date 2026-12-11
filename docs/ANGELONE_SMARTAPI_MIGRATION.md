# Angel One SmartAPI migration

## Scope and invariants

This change moves the NSE F&O signal bot's market-data provider from Upstox to Angel One SmartAPI. It does not change the configured universe, strategy rules, scoring, entry/exit levels, Telegram commands, database schema, or signal-only safety model.

- The static 150-underlying universe remains exactly 144 F&O stocks plus the six explicit index underlyings in `app/symbols.py`.
- No broker order, modify, cancel, position, or trade-book API is called. The bot remains signal-only.
- The Normal and four-engine strategy code consumes a common quote/candle interface. Provider-specific token IDs are isolated behind `ANGEL:<exchange>:<token>` keys.
- No live deployment, Render environment update, or merge is part of this source change.

## Official SmartAPI source material reviewed

The implementation is based on the following Angel One SmartAPI documentation:

1. [Market Data and WebSocket Streaming 2.0](https://smartapi.angelone.in/docs/MarketData) — authentication headers, WebSocket URL, subscription contract, binary response layout, heartbeat, live quote REST API, historical candles, and the current published rate table.
2. [User / Login Flow](https://smartapi.angelone.in/docs/User) — client code + PIN + TOTP login, JWT/refresh/feed tokens, token renewal, and session lifetime.
3. [Instruments](https://smartapi.angelone.in/docs/Instruments) — official OpenAPIScripMaster JSON URL and instrument metadata.
4. [Response Structure](https://smartapi.angelone.in/docs/ResponseStructure) — WebSocket heartbeat and packet fields.
5. [SmartAPI FAQ](https://smartapi.angelone.in/faq) — API pricing and product support.
6. [Angel One Python SDK source](https://github.com/angel-one/smartapi-python/blob/main/SmartApi/smartWebSocketV2.py) — used as a cross-check for binary offsets and connection behavior, not as the production implementation.

The official WebSocket specification documents a 30-second text heartbeat (`ping` / `pong`), three concurrent WebSocket connections per client code, and 1,000 token/mode subscriptions per session. The server recommends one mode per token. The code uses one connection for this bot.

## WebSocket subscription design

| Instrument class | Mode | Why |
|---|---|---|
| 150 configured underlyings | Quote (2) | LTP, OHLC, cumulative day volume and exchange timestamp; enough to build underlying 5-minute candles |
| Dynamically selected option contracts | Snap Quote (3) | LTP, volume, OI and best-five bid/ask depth for liquidity checks and premium tracking |

The 150 underlying subscriptions have priority. The stream reserves the remaining 850 subscription slots for option contracts and evicts older dynamic option subscriptions when necessary. The same token is never subscribed in multiple modes. Subscribe/unsubscribe changes are sent on the existing socket; reconnects replay the desired subscription set.

### Binary packet parser

The parser validates the documented packet lengths: 51 bytes for LTP, 123 bytes for Quote, and 379 bytes for Snap Quote. It reads little-endian fields, uses exchange feed time in epoch milliseconds, and converts SmartAPI's integer price fields from paise to rupees by dividing by 100.

Snap Quote depth is parsed from the ten 20-byte records. The protocol defines flag 1 as buy and 0 as sell; the parser follows those flags directly. The OI-change-percentage field is explicitly documented as dummy data and is ignored. Index feeds do not provide a sequence number, so timestamp ordering is used for those instruments.

### Connection reliability

- TLS certificate verification remains enabled.
- A text heartbeat is sent every 25 seconds, below the documented 30-second interval.
- A missing pong for 55 seconds causes a controlled reconnect.
- Reconnect uses bounded exponential backoff (up to 60 seconds), with a token refresh attempt after an authentication handshake rejection.
- Exchange timestamps and sequence numbers reject duplicate/out-of-order packets.
- Disconnects mark the active candle as incomplete. The first candle after reconnect is not promoted to a completed strategy candle.
- Health reports explicitly state `every_tick_guaranteed: false`. WebSocket streaming is not documented as a guarantee of every raw exchange tick.

## Candle and REST data flow

SmartAPI's historical endpoint returns OHLCV arrays and supports up to 100 days per FIVE_MINUTE request. The current Market Data rate table lists `getCandleData` at 2 requests/second, 40/minute and 2,000/hour. Older forum material quotes higher limits, and recent support/forum discussions report historical throttling during market hours. Angel One support has recommended retrieving historical data pre-market and using WebSockets during the session.

Accordingly:

1. The bot warms each configured symbol's prior-session 5-minute history before 09:15 IST. At the published conservative 40/minute cap, 150 requests need about four minutes, so the existing 08:40 IST prewarm window is retained.
2. During market hours, `intraday()` reads only completed 5-minute candles built from the live Quote stream. It does not repeatedly call the historical endpoint.
3. A candle is published only when the next contiguous 5-minute bucket is observed. Missing buckets, reconnect gaps, bad cumulative-volume resets, and unclosed bars are excluded rather than fabricated.
4. Historical requests during market hours are blocked by default. `ANGEL_ALLOW_HISTORICAL_MARKET_CALLS=1` exists only as an explicit operator override; it is not recommended for normal operation.
5. If the service starts after market open without a successful pre-market warmup, it will not have enough historical context for valid indicators. It must remain fail-closed rather than generating signals from an incomplete history.

The FULL Market Data REST quote endpoint remains a bounded fallback for option tracking only (50 symbols/request, conservatively paced at one request/second). Snap Quote WebSocket data is the primary source for option bid/ask/OI/volume.

## Instrument master

The official `OpenAPIScripMaster.json` is streamed and parsed incrementally to avoid loading the full file into memory. The resolver maps NSE cash equities, NSE cash index references, NFO futures, and NFO options. SmartAPI master fields are normalized as follows:

- `token` + `exch_seg` become `ANGEL:<exchange>:<token>`. Master segment labels such as `nse_cm` and `nse_fo` are normalized to the API/WebSocket exchange names `NSE` and `NFO` before requests and subscriptions.
- `name` identifies the underlying; `instrumenttype` distinguishes FUTSTK/FUTIDX/OPTSTK/OPTIDX.
- Equity/index/F&O strike and tick-size fields are normalized from the master representation (divide by 100 for NSE/NFO prices).
- `lotsize` remains the exchange lot size.
- Expiry is parsed from the master string and options are kept only within the configured selection horizon.

Universe validation remains fail-closed. If Angel One's master cannot resolve every configured symbol and eligible CE/PE option sides, the bot does not silently substitute another symbol.

## Render secrets required after review/merge

Set these in Render Dashboard → Environment. Do not paste secrets into chat or GitHub.

- `ANGEL_API_KEY`
- `ANGEL_CLIENT_CODE`
- `ANGEL_PIN`
- `ANGEL_TOTP_SECRET`
- `ANGEL_CLIENT_PUBLIC_IP` (optional override if required by SmartAPI authentication)

`ANGELONE_STREAM_ENABLED=1` and `ANGELONE_STREAM_REQUIRED=1` are the intended defaults. No Upstox token is used by the migrated runtime. Do not deploy until the Angel One credentials are configured and the independent feed smoke test is complete.

## Account connection coordination

Angel One documents a maximum of three concurrent WebSocket connections per client code. This bot uses one. The existing setup also has separate Angel One equity and commodity bot streams; if all three use the same client code and are running, this NSE F&O stream consumes the third documented connection. Check for any additional socket consumers before enabling it.

## Render egress-IP caveat

The client sends the required public-IP header and can discover the current egress IP or accept an explicit `ANGEL_CLIENT_PUBLIC_IP` override. Render's free service does not provide a guaranteed static outbound IP. If SmartAPI applies a static-IP allowlist to this API key, a free Render instance may not satisfy that requirement; verify login from the actual Render runtime before enabling the feed.

## Validation still required

Automated packet, candle, auth, subscription and universe tests must pass in CI. Before live use, run a credentialed paper-session smoke test that checks:
- login and feed-token validity;
- all 150 underlying subscriptions and dynamic option subscriptions;
- exchange timestamps, packet counts, reconnect/resubscribe and heartbeat behavior;
- bid/ask/OI/volume normalization for representative NFO options;
- completed 5-minute candles against exchange/broker chart candles;
- no signal on stale, missing, incomplete or post-reconnect bars.

A successful CI run cannot prove live Angel One feed reliability or that every raw exchange tick is delivered.
