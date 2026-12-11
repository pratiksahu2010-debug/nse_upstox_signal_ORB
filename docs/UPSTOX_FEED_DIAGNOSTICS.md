# Upstox Market Data Feed V3: diagnostics and hardening

`app/market_stream.py` is not started by `engine.py`, which runs the Angel One stream. It is
the Upstox V3 client, hardened so it can be switched in once the 403 is resolved.

## Resolve the 403 first
Run `python scripts/upstox_feed_check.py --keys-file keys.txt --seconds 180` with internet access.
- REST authorize 401/403: token problem. Try a daily OAuth access token (`UPSTOX_FEED_ACCESS_TOKEN`);
  analytics-token support for the WebSocket feed was not confirmed.
- Authorize 200 but handshake 403: another process or old instance holds a feed connection
  (limit 2), or the token is rejected by the feeder.
A feed authorize rejection no longer latches the shared REST client (`latch_auth=False`), so it
cannot disable candle scanning.

## Data-integrity behaviour
- Subscription changes send `sub`/`unsub` deltas on the live socket (no reconnect, no gap).
- Keys are subscribed in chunks of `UPSTOX_FEED_CHUNK`.
- 1-minute and 5-minute bars are built from exchange timestamps. A bar is dropped, never emitted,
  if it spans a disconnect, a volume reset, a missing bucket or has no volume baseline. Each dropped
  bucket is recorded and repaired from REST history by `backfill_once()`.
- Quiet-instrument bars close by time (`flush_due`) only while the feed is healthy.
- No feed message for `UPSTOX_FEED_STALE_SEC` in market hours forces a reconnect.
- `candle_is_current(key, interval)` is True only when the latest completed bar is the one that
  just closed and the instrument has no pending gap. Gate every CALL/PUT on it.
- `diagnostics()` exposes per-instrument tick counts, never-ticked keys, feed lag, processing time,
  dropped/missing/backfilled bars.

## Not done here
Engine wiring: the universe, client and strategy keys are Angel One keys (`ANGEL:<exchange>:<token>`).
Switching providers needs the Upstox universe (`resolve_nse`) and `UpstoxClient` selected in `engine.py`.

## Throughput and latency
- Reader/worker split: the asyncio loop only receives and enqueues frames. A separate
  `upstox-feed-worker` thread decodes protobuf and builds bars, so keepalive and reads never wait
  behind processing. The inbox is bounded (`UPSTOX_FEED_INBOX_MAX`); a full inbox drops the frame,
  marks in-flight bars incomplete and increments `inbox_overflows`. The websockets buffer filling
  (`UPSTOX_FEED_WS_MAX_QUEUE`) is treated the same way (`ws_queue_full`).
- Bar flushing waits until the inbox is drained and widens its grace by the measured feed lag.
- Bar builder uses integer maths on the exchange timestamp (about 2.5x less CPU per tick).
  `candles_frame()` is cached per instrument and rebuilt only when a bar closes (about 50x faster).
- Index keys subscribe in `ltpc`; stocks and option contracts stay on `full`.
- Compression is off by default. Reconnect delays are jittered (+/-20%) and the backoff resets only
  after a connection stayed up 30 s, so a flapping connection keeps backing off.
- A separate worker process is not implemented; use `consume_ms_max`, `inbox_depth_max` and
  `feed_lag_ms_max` from `upstox_feed_check.py` to decide whether it is ever needed.
