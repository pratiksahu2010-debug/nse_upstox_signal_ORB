"""Upstox Market Data Feed V3 client with reconnect and resubscription.

The feed supplies live quote and provider-health observations. The strategy continues to
consume only completed 5-minute candles from the existing validated candle pipeline.
Ticks are never treated as completed candles and cannot create early signals.
"""
import asyncio
import json
import logging
import math
import os
import queue
import random
import re
import threading
import time
import uuid
from collections import defaultdict, deque
from datetime import datetime, timedelta, timezone
from zoneinfo import ZoneInfo

import pandas as pd

try:  # imported lazily-safe so offline tooling can import this module
    import websockets
except ImportError:  # pragma: no cover - websockets is a hard runtime requirement
    websockets = None

from . import MarketDataFeedV3_pb2 as pb

log = logging.getLogger("upstox.market_stream")

IST = ZoneInfo("Asia/Kolkata")
SESSION_START = (9, 15)
SESSION_END = (15, 30)
OHLCV = ["open", "high", "low", "close", "volume"]
FEED_MODE = os.getenv("UPSTOX_FEED_MODE", "full").strip() or "full"
SUBSCRIBE_CHUNK = max(1, int(os.getenv("UPSTOX_FEED_CHUNK", "100") or 100))
STALE_FEED_SEC = float(os.getenv("UPSTOX_FEED_STALE_SEC", "45") or 45)
BACKFILL_INTERVAL_SEC = float(os.getenv("UPSTOX_FEED_BACKFILL_SEC", "20") or 20)
BACKFILL_KEYS_PER_CYCLE = max(1, int(os.getenv("UPSTOX_FEED_BACKFILL_KEYS", "5") or 5))
# Optional OAuth access token used only for the WebSocket authorize call. When set it
# is preferred over the analytics token, which Upstox may not accept for feeds.
FEED_ACCESS_TOKEN = os.getenv("UPSTOX_FEED_ACCESS_TOKEN", "").strip()


def _flag(name, default):
    return os.getenv(name, default).strip().lower() not in ("0", "false", "no", "off", "")


# Index feeds carry no volume, so the light LTPC mode is enough for them.
INDEX_MODE = os.getenv("UPSTOX_FEED_INDEX_MODE", "ltpc").strip() or "ltpc"
# Per-message deflate costs CPU on small protobuf frames; off unless explicitly enabled.
COMPRESSION = "deflate" if _flag("UPSTOX_FEED_COMPRESSION", "0") else None
# Frames the websockets library may buffer, and frames our own processing inbox may hold.
WS_MAX_QUEUE = max(8, int(os.getenv("UPSTOX_FEED_WS_MAX_QUEUE", "256") or 256))
INBOX_MAX = max(16, int(os.getenv("UPSTOX_FEED_INBOX_MAX", "2000") or 2000))
# Build 1-minute bars as well as 5-minute bars (set 0 if nothing consumes them).
BUILD_1M = _flag("UPSTOX_FEED_BUILD_1M", "1")
# A connection that stayed up this long resets the reconnect backoff.
STABLE_CONNECTION_SEC = 30.0

IST_OFFSET_MS = 19_800_000  # IST is a fixed UTC+05:30, no DST
DAY_MS = 86_400_000
OPEN_MS = (SESSION_START[0] * 60 + SESSION_START[1]) * 60_000
CLOSE_MS = (SESSION_END[0] * 60 + SESSION_END[1]) * 60_000


def _local_dt(local_ms):
    return datetime.fromtimestamp((local_ms - IST_OFFSET_MS) / 1000.0, tz=IST)


def _in_session(stamp):
    hm = (stamp.hour, stamp.minute)
    return stamp.weekday() < 5 and SESSION_START <= hm < SESSION_END


class _BarBuilder:
    """Builds completed N-minute bars from ticks. Incomplete bars are never emitted.

    A bar is dropped (and its bucket recorded in ``missing``) when it spans a feed gap,
    a cumulative-volume reset, a missing intermediate bucket or has no usable volume
    baseline. ``missing`` is what REST backfill repairs; nothing is dropped silently.

    The per-tick path uses integer arithmetic on the exchange millisecond timestamp
    (IST is a fixed offset) and only builds datetime objects when a bar is created.
    """

    def __init__(self, minutes, maxlen=3000):
        self.minutes = int(minutes)
        self.span = timedelta(minutes=self.minutes)
        self.span_ms = self.minutes * 60_000
        self.bars = defaultdict(lambda: deque(maxlen=maxlen))
        self.current = {}
        self.last_cum = {}
        self.day = {}
        self.gap_pending = set()
        self.missing = defaultdict(set)
        self.dropped = defaultdict(int)
        self.completed = 0
        self.out_of_order = 0
        self.last_bucket = {}
        self._cache = {}

    def _bucket(self, stamp):
        minute = stamp.minute - stamp.minute % self.minutes
        return stamp.replace(minute=minute, second=0, microsecond=0)

    def _close(self, key, bar):
        self.last_bucket[key] = bar["bucket"]
        reason = bar.get("incomplete_reason")
        if reason:
            self.dropped[reason] += 1
            self.missing[key].add(bar["timestamp"])
            return
        self.bars[key].append({k: bar[k] for k in ("timestamp", *OHLCV)})
        self._cache.pop(key, None)
        self.missing[key].discard(bar["timestamp"])
        self.completed += 1

    def _note_missing(self, key, first_bucket, until_bucket):
        t = first_bucket
        while t < until_bucket:
            self.missing[key].add(_local_dt(t))
            t += self.span_ms

    def update(self, key, ltp, cumulative, stamp_ms):
        local = int(stamp_ms) + IST_OFFSET_MS
        day, ms_of_day = divmod(local, DAY_MS)
        if (day + 3) % 7 >= 5:  # 1970-01-01 was a Thursday; Saturday/Sunday
            return
        if ms_of_day >= CLOSE_MS:
            cur = self.current.get(key)
            if cur and cur["bucket"] + self.span_ms <= local:
                self._close(key, cur)
                self.current.pop(key, None)
            return
        if ms_of_day < OPEN_MS:
            return
        bucket = local - local % self.span_ms
        index = key.startswith("NSE_INDEX|")
        try:
            cumulative = int(cumulative) if cumulative is not None else None
        except (TypeError, ValueError):
            cumulative = None
        if self.day.get(key) != day:
            first_seen = key not in self.day
            self.day[key] = day
            self.current.pop(key, None)
            self.last_cum.pop(key, None)
            self.last_bucket.pop(key, None)
            self.missing.pop(key, None)
            if not first_seen:
                self.gap_pending.discard(key)
        prev = self.last_cum.get(key)
        problem = None
        if index:
            delta = 0.0  # indices carry no traded volume; do not flag them incomplete
        elif cumulative is None or cumulative < 0:
            delta, problem = 0.0, "missing_cumulative_volume"
        elif prev is None:
            at_open = bucket % DAY_MS == OPEN_MS
            delta = float(cumulative) if at_open else 0.0
            problem = None if at_open else "initial_cumulative_volume_baseline"
        elif cumulative < prev:
            delta, problem = 0.0, "cumulative_volume_reset"
        else:
            delta = float(cumulative - prev)

        def fresh(volume, why):
            return {"bucket": bucket, "timestamp": _local_dt(bucket), "open": ltp,
                    "high": ltp, "low": ltp, "close": ltp, "volume": volume,
                    "incomplete_reason": why}

        cur = self.current.get(key)
        if cur is None:
            last = self.last_bucket.get(key)
            if last is not None:
                if bucket <= last:
                    # A late tick for a bucket that was already closed (for example by a
                    # time flush) must not start a duplicate bar for that bucket.
                    self.out_of_order += 1
                    return
                if bucket != last + self.span_ms:
                    delta, problem = 0.0, "missing_intermediate_bucket"
                    self._note_missing(key, last + self.span_ms, bucket)
            self.current[key] = fresh(delta, "feed_gap" if key in self.gap_pending else problem)
            self.gap_pending.discard(key)
        elif bucket == cur["bucket"]:
            if ltp > cur["high"]:
                cur["high"] = ltp
            if ltp < cur["low"]:
                cur["low"] = ltp
            cur["close"] = ltp
            cur["volume"] += delta
            if problem:
                cur["incomplete_reason"] = cur["incomplete_reason"] or problem
        elif bucket > cur["bucket"]:
            contiguous = bucket == cur["bucket"] + self.span_ms
            self._close(key, cur)
            if not contiguous:
                # Volume delta now spans several buckets; discard it and rebaseline.
                delta, problem = 0.0, "missing_intermediate_bucket"
                self._note_missing(key, cur["bucket"] + self.span_ms, bucket)
            self.current[key] = fresh(delta, "feed_gap" if key in self.gap_pending else problem)
            self.gap_pending.discard(key)
        else:
            self.out_of_order += 1
            return
        if cumulative is not None:
            self.last_cum[key] = cumulative

    def flush_due(self, now_ms, grace_ms=2000):
        """Close bars whose bucket ended, so a quiet instrument's bar is not held back
        until its next tick. Only bars with no incompleteness flag are emitted."""
        now_local = int(now_ms) + IST_OFFSET_MS
        for key, cur in list(self.current.items()):
            if now_local - (cur["bucket"] + self.span_ms) >= grace_ms:
                self._close(key, cur)
                self.current.pop(key, None)

    def mark_gap(self, keys):
        for key in keys:
            self.gap_pending.add(key)
        for key, cur in self.current.items():
            cur["incomplete_reason"] = cur.get("incomplete_reason") or "websocket_disconnect"
            self.gap_pending.add(key)

    def frame(self, key):
        """Completed bars as a DataFrame. The frame is rebuilt only when a bar closes (or is
        backfilled); callers get a private copy so they may mutate it freely."""
        cached = self._cache.get(key)
        if cached is None:
            rows = list(self.bars.get(key, ()))
            if not rows:
                return pd.DataFrame(columns=OHLCV)
            cached = pd.DataFrame(rows).set_index("timestamp").sort_index()[OHLCV]
            self._cache[key] = cached
        return cached.copy()

    def merge(self, key, frame, now):
        """Insert REST-fetched completed bars for buckets this builder dropped."""
        wanted = self.missing.get(key)
        if not wanted or frame is None or len(frame) == 0:
            return 0
        have = {r["timestamp"] for r in self.bars.get(key, ())}
        added = 0
        for ts, row in frame.iterrows():
            ts = ts.to_pydatetime() if hasattr(ts, "to_pydatetime") else ts
            if ts.tzinfo is None:
                ts = ts.replace(tzinfo=IST)
            ts = ts.astimezone(IST)
            if ts not in wanted or ts in have or ts + self.span > now:
                continue
            try:
                values = {c: float(row[c]) for c in OHLCV}
            except (KeyError, TypeError, ValueError):
                continue
            if not all(math.isfinite(v) for v in values.values()):
                continue
            self.bars[key].append({"timestamp": ts, **values})
            wanted.discard(ts)
            added += 1
        if added:
            ordered = sorted(self.bars[key], key=lambda r: r["timestamp"])
            self.bars[key].clear()
            self.bars[key].extend(ordered)
            self._cache.pop(key, None)
        return added


class FeedAuthorizeError(RuntimeError):
    """REST authorize call rejected; status_code lets retry/diagnostics treat it as 401/403."""

    def __init__(self, status_code, message):
        super().__init__(message)
        self.status_code = int(status_code)


class UpstoxMarketStream:
    def __init__(self, client):
        self.client = client
        self._keys = []
        self._stop = threading.Event()
        self._resubscribe = threading.Event()
        self._thread = None
        self._lock = threading.Lock()
        self._quotes = {}
        self.connected = False
        self.last_message_at = None
        self.last_quote_at = None
        self.last_error = ""
        self.last_handshake_status = None
        self.last_handshake_request_id = None
        self.last_handshake_server = None
        self.last_handshake_reason = None
        self.retry_after_at = None
        self.reconnects = 0
        self.ticks = 0
        self.token_source = "feed_access_token" if FEED_ACCESS_TOKEN else self._client_token_source()
        self._builders = ({1: _BarBuilder(1)} if BUILD_1M else {})
        self._builders[5] = _BarBuilder(5)
        self._rng = random.Random()
        self._inbox = queue.Queue(maxsize=INBOX_MAX)
        self._worker = None
        self._worker_stop = threading.Event()
        self._processing = False
        self.inbox_depth_max = 0
        self.inbox_overflows = 0
        self.ws_backlog_max = 0
        self.ws_queue_full = 0
        self.decode_errors = 0
        self._tick_counts = defaultdict(int)
        self._last_tick_mono = {}
        self._last_msg_mono = time.monotonic()
        self._consume_calls = 0
        self._consume_ms_total = 0.0
        self._consume_ms_max = 0.0
        self.feed_lag_ms_last = None
        self.feed_lag_ms_max = 0.0
        self.sub_messages = 0
        self.backfilled_bars = 0
        self.backfill_errors = 0
        self._backfill_attempts = defaultdict(int)
        self._backfill_future = None
        self.hint = ""

    @staticmethod
    def _client_token_source():
        try:
            from .config import UPSTOX_TOKEN_SOURCE
            return UPSTOX_TOKEN_SOURCE
        except Exception:  # pragma: no cover
            return "client_token"

    def start(self, instrument_keys):
        self.set_keys(instrument_keys)
        if not self._keys:
            return
        if self._thread is not None and self._thread.is_alive():
            return
        # A dead worker must not permanently disable the feed. Clear a prior
        # stop flag and create a fresh worker whenever start is called again.
        self._stop.clear()
        self._resubscribe.clear()
        self._thread = threading.Thread(
            target=lambda: asyncio.run(self._run()),
            name="upstox-market-feed",
            daemon=True,
        )
        self._thread.start()

    def set_keys(self, instrument_keys):
        new_keys = sorted(set(key for key in instrument_keys if key))
        with self._lock:
            changed = new_keys != self._keys
            self._keys = new_keys
            if changed:
                # A quote for the previous subscription set must not make a
                # newly expanded/replaced subscription set look fresh.
                self.last_quote_at = None
            # The engine rotates option subscriptions during the session. Keep
            # cached quote state only for currently subscribed instruments.
            active_keys = set(new_keys)
            self._quotes = {
                key: quote for key, quote in self._quotes.items()
                if key in active_keys
            }
        if changed and self._thread is not None and self._thread.is_alive():
            self._resubscribe.set()

    def stop(self):
        self._stop.set()
        if self._thread and self._thread.is_alive():
            self._thread.join(timeout=4)
        with self._lock:
            self.connected = False

    def quote(self, instrument_key):
        with self._lock:
            value = self._quotes.get(instrument_key)
            return dict(value) if value is not None else None

    def wait_for_quotes(self, instrument_keys, max_age_sec=20.0,
                        timeout_sec=2.0, poll_sec=0.1):
        """Wait briefly for fresh first ticks after a lazy option subscription.

        Exchange timestamps, not local receipt time, determine freshness. A
        missing/stale quote remains missing when the bounded wait expires.
        """
        import time

        keys = list(dict.fromkeys(key for key in instrument_keys if key))
        deadline = time.monotonic() + max(0.0, float(timeout_sec))
        while True:
            now_ms = time.time() * 1000.0
            fresh = {}
            for key in keys:
                quote = self.quote(key)
                if not quote:
                    continue
                try:
                    stamp_ms = float(quote.get("exchange_ts_ms") or 0)
                    age_sec = (now_ms - stamp_ms) / 1000.0
                except (TypeError, ValueError):
                    continue
                if 0.0 <= age_sec <= max(0.0, float(max_age_sec)):
                    fresh[key] = quote
            if len(fresh) == len(keys) or time.monotonic() >= deadline:
                return fresh
            time.sleep(min(max(0.01, float(poll_sec)),
                           max(0.0, deadline - time.monotonic())))

    def diagnostics(self):
        with self._lock:
            last_message_at = self.last_message_at
            last_quote_at = self.last_quote_at
            connected = self.connected
            keys = len(self._keys)
            ticks = self.ticks
            reconnects = self.reconnects
            last_error = self.last_error
            last_handshake_status = self.last_handshake_status
            last_handshake_request_id = self.last_handshake_request_id
            last_handshake_server = self.last_handshake_server
            last_handshake_reason = self.last_handshake_reason
            retry_after_at = self.retry_after_at
            cache_size = len(self._quotes)
            mono = time.monotonic()
            subscribed = set(self._keys)
            ticked = [k for k in subscribed if self._tick_counts.get(k)]
            never = sorted(subscribed - set(ticked))
            stale = [k for k in ticked if mono - self._last_tick_mono.get(k, 0) > 60]
            counts = sorted(self._tick_counts[k] for k in ticked)
            calls = self._consume_calls
            consume_avg = (self._consume_ms_total / calls) if calls else None
            b1, b5 = self._builders.get(1), self._builders[5]
            empty = _BarBuilder(1)
            b1 = b1 or empty
            extra = {
                "token_source": self.token_source,
                "hint": self.hint,
                "instruments_ticked": len(ticked),
                "instruments_never_ticked": len(never),
                "never_ticked_sample": never[:10],
                "instruments_stale_60s": len(stale),
                "ticks_per_instrument_min": counts[0] if counts else None,
                "ticks_per_instrument_median": counts[len(counts) // 2] if counts else None,
                "ticks_per_instrument_max": counts[-1] if counts else None,
                "consume_ms_avg": round(consume_avg, 3) if consume_avg is not None else None,
                "consume_ms_max": round(self._consume_ms_max, 3),
                "feed_lag_ms_last": self.feed_lag_ms_last,
                "feed_lag_ms_max": round(self.feed_lag_ms_max, 1),
                "sub_messages": self.sub_messages,
                "bars_completed_1m": b1.completed,
                "bars_completed_5m": b5.completed,
                "bars_dropped_5m": dict(b5.dropped),
                "bars_dropped_1m": dict(b1.dropped),
                "bars_missing_5m": sum(len(v) for v in b5.missing.values()),
                "bars_missing_1m": sum(len(v) for v in b1.missing.values()),
                "bars_out_of_order": b1.out_of_order + b5.out_of_order,
                "backfilled_bars": self.backfilled_bars,
                "backfill_errors": self.backfill_errors,
                "inbox_depth": self._inbox.qsize(),
                "inbox_depth_max": self.inbox_depth_max,
                "inbox_capacity": INBOX_MAX,
                "inbox_overflows": self.inbox_overflows,
                "ws_backlog_max": self.ws_backlog_max,
                "ws_queue_full": self.ws_queue_full,
                "decode_errors": self.decode_errors,
                "compression": COMPRESSION,
                "one_minute_bars_enabled": 1 in self._builders,
            }
        def age_seconds(value):
            if not value:
                return None
            try:
                stamp = datetime.fromisoformat(value)
                if stamp.tzinfo is None:
                    stamp = stamp.replace(tzinfo=timezone.utc)
                return max(0.0, (datetime.now(timezone.utc) - stamp.astimezone(timezone.utc)).total_seconds())
            except (TypeError, ValueError, OverflowError):
                return None

        message_age = age_seconds(last_message_at)
        quote_age = age_seconds(last_quote_at)
        return {
            **extra,
            "connected": connected,
            "thread_alive": bool(self._thread and self._thread.is_alive()),
            "subscribed_symbols": keys,
            "ticks": ticks,
            "reconnects": reconnects,
            "last_message_at": last_message_at,
            "last_message_age_sec": round(message_age, 2) if message_age is not None else None,
            "last_quote_at": last_quote_at,
            "last_quote_age_sec": round(quote_age, 2) if quote_age is not None else None,
            "last_error": last_error,
            "last_handshake_status": last_handshake_status,
            "last_handshake_request_id": last_handshake_request_id,
            "last_handshake_server": last_handshake_server,
            "last_handshake_reason": last_handshake_reason,
            "retry_in_sec": (
                round(max(0.0, retry_after_at - time.monotonic()), 1)
                if retry_after_at is not None else 0.0
            ),
            "quote_cache_size": cache_size,
        }

    async def _wait_or_stop(self, delay: float):
        """Wait through reconnect backoff, but wake promptly when stop is requested."""
        loop = asyncio.get_running_loop()
        deadline = loop.time() + max(0.0, float(delay))
        while not self._stop.is_set():
            remaining = deadline - loop.time()
            if remaining <= 0:
                return
            await asyncio.sleep(min(0.1, remaining))

    @staticmethod
    def _handshake_status(exc):
        """Return the HTTP status from websockets 12/13 handshake exceptions."""
        status = getattr(exc, "status_code", None)
        if status is None:
            response = getattr(exc, "response", None)
            status = getattr(response, "status_code", None)
        try:
            return int(status) if status is not None else None
        except (TypeError, ValueError):
            return None

    @staticmethod
    def _handshake_metadata(exc):
        """Extract provider support metadata without exposing the one-time URL or body."""
        response = getattr(exc, "response", None)
        headers = getattr(response, "headers", None) or getattr(exc, "headers", None) or {}
        def header(*names):
            for name in names:
                try: value = headers.get(name)
                except Exception: value = None
                if value not in (None, ""): return str(value)[:160]
            return None
        reason = (getattr(response, "reason_phrase", None)
                  or getattr(response, "reason", None)
                  or getattr(exc, "reason", None))
        return {
            "request_id": header("x-request-id", "request-id", "x-correlation-id", "x-amzn-requestid"),
            "server": header("server"),
            "reason": str(reason)[:100] if reason else None,
        }

    @staticmethod
    def _retry_delay(status, fallback):
        """Avoid hammering Upstox when it rejects a WebSocket handshake."""
        if status in (401, 403):
            # Authentication/authorization failures are not transient network
            # blips. Pause before requesting another single-use feed URL.
            return 300.0
        try:
            return min(30.0, max(1.0, float(fallback)))
        except (TypeError, ValueError):
            return 5.0

    # ------------------------------------------------------------------ authorize
    def _authorize(self):
        """Return the one-time wss:// URI.

        A 401/403 raised here is a REST token problem and is reported as such, kept
        separate from a WebSocket handshake rejection. The call never latches the
        shared REST client into an auth-failed state, so a feed-token problem cannot
        disable candle/REST scanning.
        """
        path = "/v3/feed/market-data-feed/authorize"
        if FEED_ACCESS_TOKEN:
            import requests
            from .upstox import BASE
            resp = requests.get(
                BASE + path,
                headers={"Authorization": f"Bearer {FEED_ACCESS_TOKEN}",
                         "Accept": "application/json"},
                timeout=(5, 15),
            )
            if resp.status_code != 200:
                raise FeedAuthorizeError(resp.status_code, f"authorize HTTP {resp.status_code}")
            auth = resp.json()
        else:
            try:
                auth = self.client._get(path, retries=1, latch_auth=False)
            except Exception as exc:
                found = re.search(r"\b(401|403)\b", str(exc))
                if found:
                    raise FeedAuthorizeError(int(found.group(1)), str(exc)[:160]) from exc
                raise
        uri = (auth.get("data") or {}).get("authorized_redirect_uri")
        if not uri or not uri.startswith("wss://"):
            raise RuntimeError("Upstox did not return a valid authorized WebSocket URI")
        return uri

    @staticmethod
    def _hint_for(status, from_authorize):
        if status in (401, 403):
            where = "authorize (REST)" if from_authorize else "WebSocket handshake"
            return (f"HTTP {status} at {where}: confirm the token type accepted for the market feed "
                    "(try a daily OAuth access token via UPSTOX_FEED_ACCESS_TOKEN), that it is not "
                    "expired, and that no other process/instance holds a feed connection (limit 2).")
        return ""

    # ------------------------------------------------------------------ subscriptions
    @staticmethod
    def _mode_for(key):
        """Stocks and option contracts need FULL (cumulative volume, OI, depth). Index feeds
        have no volume, so the much lighter LTPC mode is used for them."""
        return INDEX_MODE if key.startswith(("NSE_INDEX|", "BSE_INDEX|")) else FEED_MODE

    async def _sync_subscriptions(self, ws, sent):
        """Apply only the subscription difference on the live socket; never reconnect.

        Closing the socket to change subscriptions opens a data gap on every instrument.
        """
        with self._lock:
            desired = set(self._keys)
        remove = sorted(sent - desired)
        add = sorted(desired - sent)
        for i in range(0, len(remove), SUBSCRIBE_CHUNK):
            await ws.send(json.dumps({
                "guid": str(uuid.uuid4()), "method": "unsub",
                "data": {"instrumentKeys": remove[i:i + SUBSCRIBE_CHUNK]},
            }).encode("utf-8"))
            self.sub_messages += 1
        by_mode = defaultdict(list)
        for key in add:
            by_mode[self._mode_for(key)].append(key)
        n = 0
        for mode in sorted(by_mode):
            keys = by_mode[mode]
            for i in range(0, len(keys), SUBSCRIBE_CHUNK):
                if n:
                    await asyncio.sleep(0.05)
                n += 1
                await ws.send(json.dumps({
                    "guid": str(uuid.uuid4()), "method": "sub",
                    "data": {"mode": mode, "instrumentKeys": keys[i:i + SUBSCRIBE_CHUNK]},
                }).encode("utf-8"))
                self.sub_messages += 1
        sent.clear()
        sent.update(desired)

    # ------------------------------------------------------------------ gaps / housekeeping
    def _mark_gap(self):
        with self._lock:
            keys = list(self._keys)
            for builder in self._builders.values():
                builder.mark_gap(keys)
            self.last_quote_at = None

    def _feed_healthy(self):
        return self.connected and (time.monotonic() - self._last_msg_mono) <= 10.0

    def _housekeeping(self):
        """Flush due bars (only while the feed is healthy) and detect a silent feed."""
        now = datetime.now(IST)
        # Flush only when every received frame has been applied; otherwise a bar could be
        # closed while its last ticks still sit in the inbox. Grace widens with feed lag.
        if self._feed_healthy() and self._inbox.unfinished_tasks == 0:
            now_ms = time.time() * 1000.0
            grace_ms = 2000.0 + max(0.0, float(self.feed_lag_ms_last or 0.0))
            with self._lock:
                for builder in self._builders.values():
                    builder.flush_due(now_ms, grace_ms)
        if _in_session(now) and (time.monotonic() - self._last_msg_mono) > STALE_FEED_SEC:
            raise ConnectionError(
                f"no feed message for {STALE_FEED_SEC:.0f}s during market hours; reconnecting")

    def backfill_once(self):
        """Repair dropped bars from REST history. Blocking; runs in an executor thread."""
        intraday = getattr(self.client, "intraday", None)
        if not callable(intraday):
            return 0
        now = datetime.now(IST)
        total = 0
        for minutes, builder in self._builders.items():
            with self._lock:
                keys = [k for k, v in builder.missing.items()
                        if v and self._backfill_attempts[(minutes, k)] < 6]
            for key in keys[:BACKFILL_KEYS_PER_CYCLE]:
                self._backfill_attempts[(minutes, key)] += 1
                try:
                    frame = intraday(key, minutes)
                except Exception as exc:
                    self.backfill_errors += 1
                    log.warning("REST backfill failed for %s (%dm): %s", key, minutes,
                                type(exc).__name__)
                    return total
                with self._lock:
                    added = builder.merge(key, frame, now)
                    if added:
                        self._backfill_attempts[(minutes, key)] = 0
                total += added
        self.backfilled_bars += total
        return total

    def _maybe_backfill(self, loop, state):
        if time.monotonic() - state["last"] < BACKFILL_INTERVAL_SEC:
            return
        future = self._backfill_future
        if future is not None and not future.done():
            return
        with self._lock:
            pending = any(v for b in self._builders.values() for v in b.missing.values())
        state["last"] = time.monotonic()
        if pending and self.connected:
            self._backfill_future = loop.run_in_executor(None, self.backfill_once)

    # ------------------------------------------------------------------ processing worker
    def _worker_loop(self, stop):
        """Parse and apply frames off the network thread so reading and keepalive never
        wait behind protobuf decoding or bar building."""
        while not stop.is_set():
            try:
                payload = self._inbox.get(timeout=0.5)
            except queue.Empty:
                continue
            self._processing = True
            try:
                self._consume(payload)
            except Exception:
                # A frame we cannot decode is lost data: treat it as a gap.
                self.decode_errors += 1
                log.exception("Upstox feed frame could not be processed")
                self._mark_gap()
            finally:
                self._processing = False
                self._inbox.task_done()

    def _start_worker(self):
        if self._worker is not None and self._worker.is_alive():
            return
        self._worker_stop = threading.Event()
        self._worker = threading.Thread(target=self._worker_loop, args=(self._worker_stop,),
                                        name="upstox-feed-worker", daemon=True)
        self._worker.start()

    def _stop_worker(self):
        self._worker_stop.set()
        worker = self._worker
        if worker is not None and worker.is_alive():
            worker.join(timeout=2.0)
        self._worker = None

    def _enqueue(self, payload):
        """Hand a frame to the worker without ever blocking the network loop. A full inbox
        means data is being dropped, so every bar in flight is marked incomplete."""
        try:
            self._inbox.put_nowait(payload)
        except queue.Full:
            self.inbox_overflows += 1
            self._mark_gap()
            if self.inbox_overflows == 1 or self.inbox_overflows % 100 == 0:
                log.error("Upstox feed inbox full (%d frames); dropped frame #%d and marked "
                          "in-flight bars incomplete", INBOX_MAX, self.inbox_overflows)
            return
        depth = self._inbox.qsize()
        if depth > self.inbox_depth_max:
            self.inbox_depth_max = depth

    def _check_ws_backlog(self, ws):
        """The websockets library stops reading (TCP backpressure) once its own buffer is
        full. Reaching that point means we are not keeping up, so treat it as a gap."""
        try:
            backlog = len(getattr(ws, "messages", None) or ())
        except TypeError:
            return
        if backlog > self.ws_backlog_max:
            self.ws_backlog_max = backlog
        if backlog >= WS_MAX_QUEUE - 1:
            self.ws_queue_full += 1
            self._mark_gap()

    async def _drain_inbox(self, timeout=2.0):
        """Let already-received frames finish before the gap is marked, so frames from the
        dead connection cannot be applied after the gap flag and look like clean data."""
        deadline = time.monotonic() + timeout
        while self._inbox.unfinished_tasks and time.monotonic() < deadline:
            await asyncio.sleep(0.02)

    def _jittered(self, delay):
        """Spread reconnects so many clients do not retry in lockstep after an outage."""
        return float(delay) * (0.8 + 0.4 * self._rng.random())

    # ------------------------------------------------------------------ main loop
    async def _run(self):
        if websockets is None:
            raise RuntimeError("the 'websockets' package is not installed")
        delay = 1.0
        loop = asyncio.get_running_loop()
        self._start_worker()
        try:
            while not self._stop.is_set():
                sent = set()
                from_authorize = True
                up_since = None
                try:
                    uri = await loop.run_in_executor(None, self._authorize)
                    from_authorize = False
                    async with websockets.connect(
                        uri,
                        extra_headers={"Accept": "*/*"},
                        ping_interval=20,
                        close_timeout=5,
                        max_size=4 * 1024 * 1024,
                        max_queue=WS_MAX_QUEUE,
                        compression=COMPRESSION,
                    ) as ws:
                        with self._lock:
                            self.connected = True
                            self.last_error = ""
                            self.hint = ""
                            self.last_handshake_status = None
                            self.last_handshake_request_id = None
                            self.last_handshake_server = None
                            self.last_handshake_reason = None
                            self.retry_after_at = None
                            self._last_msg_mono = time.monotonic()
                        up_since = time.monotonic()
                        await self._sync_subscriptions(ws, sent)
                        backfill_state = {"last": time.monotonic()}
                        last_housekeeping = 0.0
                        while not self._stop.is_set():
                            if self._resubscribe.is_set():
                                self._resubscribe.clear()
                                await self._sync_subscriptions(ws, sent)
                            try:
                                payload = await asyncio.wait_for(ws.recv(), timeout=1.0)
                            except asyncio.TimeoutError:
                                payload = None
                            if payload is not None:
                                if isinstance(payload, str):
                                    payload = payload.encode("utf-8")
                                self._last_msg_mono = time.monotonic()
                                self._enqueue(payload)
                                self._check_ws_backlog(ws)
                            if time.monotonic() - last_housekeeping >= 1.0:
                                last_housekeeping = time.monotonic()
                                self._housekeeping()
                                self._maybe_backfill(loop, backfill_state)
                except Exception as exc:
                    status = self._handshake_status(exc)
                    handshake_meta = self._handshake_metadata(exc)
                    if up_since is not None and time.monotonic() - up_since >= STABLE_CONNECTION_SEC:
                        delay = 1.0  # a stable connection earns a fresh backoff; a flapping one does not
                    retry_delay = self._jittered(self._retry_delay(status, delay))
                    await self._drain_inbox()
                    self._mark_gap()
                    with self._lock:
                        self.connected = False
                        self.last_error = f"{type(exc).__name__}: {str(exc)[:180]}"
                        self.hint = self._hint_for(status, from_authorize)
                        self.last_handshake_status = status
                        self.last_handshake_request_id = handshake_meta["request_id"]
                        self.last_handshake_server = handshake_meta["server"]
                        self.last_handshake_reason = handshake_meta["reason"]
                        self.retry_after_at = time.monotonic() + retry_delay
                        self.reconnects += 1
                    if not self._stop.is_set():
                        # Never log the one-time authorized URI, query code, or bearer token.
                        if status in (401, 403):
                            log.error(
                                "Upstox market feed %s rejected (HTTP %s); cooling down %.0fs. "
                                "REST candle scanning remains independent. token_source=%s "
                                "provider_request_id=%s. %s",
                                "authorize" if from_authorize else "handshake", status,
                                retry_delay, self.token_source,
                                handshake_meta["request_id"] or "unavailable", self.hint,
                            )
                            delay = 1.0
                        else:
                            log.warning(
                                "Upstox market feed disconnected; retrying in %.1fs: %s",
                                retry_delay, self.last_error,
                            )
                            delay = min(30.0, delay * 2)
                        await self._wait_or_stop(retry_delay)
        finally:
            self._stop_worker()
            with self._lock:
                self.connected = False

    # ------------------------------------------------------------------ candle access
    def candles_frame(self, key, interval=5):
        builder = self._builders.get(int(interval))
        if builder is None:
            return pd.DataFrame(columns=OHLCV)
        with self._lock:
            return builder.frame(key)

    def candle_is_current(self, key, interval=5, now=None, grace_sec=3.0):
        """True only when the newest completed bar is the one that just closed and the
        instrument has no pending feed gap. Signals must be gated on this."""
        builder = self._builders.get(int(interval))
        if builder is None:
            return False
        now = (now or datetime.now(IST)).astimezone(IST)
        span = timedelta(minutes=builder.minutes)
        start = builder._bucket(now)
        expected = start - span if (now - start).total_seconds() >= grace_sec else start - 2 * span
        with self._lock:
            if key in builder.gap_pending or builder.missing.get(key):
                return False
            rows = builder.bars.get(key)
            return bool(rows) and rows[-1]["timestamp"] >= expected

    def _consume(self, payload):
        started = time.perf_counter()
        response = pb.FeedResponse()
        response.ParseFromString(payload)
        now = datetime.now(timezone.utc).isoformat(timespec="seconds")
        updates = {}
        for key, feed in response.feeds.items():
            kind = feed.WhichOneof("FeedUnion")
            market_body = None
            first_level_body = None
            if kind == "ltpc":
                ltpc = feed.ltpc
            elif kind == "fullFeed":
                union = feed.fullFeed.WhichOneof("FullFeedUnion")
                if union == "marketFF":
                    market_body = feed.fullFeed.marketFF
                    ltpc = market_body.ltpc
                elif union == "indexFF":
                    ltpc = feed.fullFeed.indexFF.ltpc
                else:
                    continue
            elif kind == "firstLevelWithGreeks":
                first_level_body = feed.firstLevelWithGreeks
                ltpc = first_level_body.ltpc
            else:
                continue

            ltp = float(ltpc.ltp)
            exchange_ts_ms = int(ltpc.ltt)
            # A protobuf default (0) or non-finite price is not a real quote.
            # It must not make the feed look fresh to /ready or option tracking.
            if not math.isfinite(ltp) or ltp <= 0 or exchange_ts_ms <= 0:
                continue
            quote = {
                "ltp": ltp,
                "exchange_ts_ms": exchange_ts_ms,
                "received_at": now,
                "volume": None,
                "oi": None,
                "bid": None,
                "ask": None,
                "bid_qty": None,
                "ask_qty": None,
            }
            if market_body is not None:
                quote["volume"] = int(market_body.vtt)
                quote["oi"] = float(market_body.oi)
                levels = market_body.marketLevel.bidAskQuote
                if levels:
                    quote["bid"] = float(levels[0].bidP)
                    quote["ask"] = float(levels[0].askP)
                    quote["bid_qty"] = int(levels[0].bidQ)
                    quote["ask_qty"] = int(levels[0].askQ)
            elif first_level_body is not None:
                quote["volume"] = int(first_level_body.vtt)
                quote["oi"] = float(first_level_body.oi)
                quote["bid"] = float(first_level_body.firstDepth.bidP)
                quote["ask"] = float(first_level_body.firstDepth.askP)
                quote["bid_qty"] = int(first_level_body.firstDepth.bidQ)
                quote["ask_qty"] = int(first_level_body.firstDepth.askQ)
            updates[key] = quote

        with self._lock:
            accepted = 0
            for key, quote in updates.items():
                previous = self._quotes.get(key)
                previous_ts = int(previous.get("exchange_ts_ms") or 0) if previous else 0
                incoming_ts = int(quote.get("exchange_ts_ms") or 0)
                # Upstox WebSocket delivery can be reordered or duplicated.
                # Only a strictly newer exchange timestamp refreshes quote
                # freshness; duplicate ticks must not keep a dead feed alive.
                if previous_ts > 0 and incoming_ts <= previous_ts:
                    continue
                self._quotes[key] = quote
                accepted += 1
                self._tick_counts[key] += 1
                self._last_tick_mono[key] = time.monotonic()
                for builder in self._builders.values():
                    builder.update(key, quote["ltp"], quote.get("volume"), incoming_ts)
            if accepted:
                lag = time.time() * 1000.0 - max(
                    int(q.get("exchange_ts_ms") or 0) for q in updates.values())
                self.feed_lag_ms_last = round(lag, 1)
                self.feed_lag_ms_max = max(self.feed_lag_ms_max, lag)
            self.ticks += accepted
            self.last_message_at = now
            if accepted:
                self.last_quote_at = now
            self.connected = True
            elapsed_ms = (time.perf_counter() - started) * 1000.0
            self._consume_calls += 1
            self._consume_ms_total += elapsed_ms
            self._consume_ms_max = max(self._consume_ms_max, elapsed_ms)
