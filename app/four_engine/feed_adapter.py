"""Read-only adapter over the existing Upstox latest-quote cache.

This module does not change or wrap the WebSocket connection itself. It polls
UpstoxMarketStream.quote() and converts the cached payload to Tick records.

IMPORTANT LIMITATION (Option A): the upstream stream retains only the latest
quote per instrument. Polling this cache cannot guarantee every incoming tick
is observed; intermediate ticks may be overwritten before the next poll.
"""
from datetime import datetime, timezone
from typing import Iterable
import math
import time

from ..config import IST
from .config import FOUR_ENGINE_CONFIG
from .models import Tick


class LatestQuoteAdapter:
    def __init__(self, stream, max_age_seconds=None):
        self.stream = stream
        self.max_age_seconds = (
            FOUR_ENGINE_CONFIG.max_quote_age_seconds
            if max_age_seconds is None else float(max_age_seconds)
        )
        self.last_seen_exchange_ts: dict[str, int] = {}
        self.poll_count = 0
        self.accepted_count = 0
        self.stale_count = 0
        self.invalid_count = 0

    @staticmethod
    def _optional_number(value, cast=float):
        if value is None:
            return None
        try:
            number = cast(value)
            return number if math.isfinite(float(number)) else None
        except (TypeError, ValueError, OverflowError):
            return None

    def read(self, instrument_key: str, now_epoch: float | None = None):
        self.poll_count += 1
        raw = self.stream.quote(instrument_key)
        if not isinstance(raw, dict):
            self.invalid_count += 1
            return None

        stamp_ms = self._optional_number(raw.get("exchange_ts_ms"), int)
        ltp = self._optional_number(raw.get("ltp"))
        if not stamp_ms or not ltp or ltp <= 0:
            self.invalid_count += 1
            return None

        current_epoch = time.time() if now_epoch is None else float(now_epoch)
        age = current_epoch - (stamp_ms / 1000.0)
        if age < 0 or age > self.max_age_seconds:
            self.stale_count += 1
            return None

        exchange_time = datetime.fromtimestamp(stamp_ms / 1000.0, tz=timezone.utc).astimezone(IST)
        tick = Tick(
            instrument_key=instrument_key,
            exchange_time=exchange_time,
            exchange_ts_ms=int(stamp_ms),
            ltp=float(ltp),
            cumulative_volume=self._optional_number(raw.get("volume"), int),
            oi=self._optional_number(raw.get("oi")),
            bid=self._optional_number(raw.get("bid")),
            ask=self._optional_number(raw.get("ask")),
            bid_qty=self._optional_number(raw.get("bid_qty"), int),
            ask_qty=self._optional_number(raw.get("ask_qty"), int),
            received_at=datetime.now(timezone.utc),
        )
        self.accepted_count += 1
        return tick

    def snapshot(self, instrument_keys: Iterable[str], now_epoch: float | None = None) -> dict[str, Tick]:
        """Return current fresh cache values; repeated values may be returned.

        Consumers must use exchange_ts_ms to detect whether a genuinely newer
        quote has appeared. A repeated snapshot is not a new tick.
        """
        result = {}
        for key in instrument_keys:
            tick = self.read(key, now_epoch=now_epoch)
            if tick is not None:
                result[key] = tick
        return result

    def is_new_tick(self, tick: Tick) -> bool:
        previous = self.last_seen_exchange_ts.get(tick.instrument_key, 0)
        if tick.exchange_ts_ms <= previous:
            return False
        self.last_seen_exchange_ts[tick.instrument_key] = tick.exchange_ts_ms
        return True

    def reset_after_reconnect(self):
        """Forget local de-duplication cursors; do not fabricate missed ticks."""
        self.last_seen_exchange_ts.clear()

    def diagnostics(self) -> dict:
        return {
            "mode": "latest_quote_polling",
            "every_tick_guaranteed": False,
            "poll_count": self.poll_count,
            "accepted_quote_reads": self.accepted_count,
            "stale_quote_reads": self.stale_count,
            "invalid_quote_reads": self.invalid_count,
            "tracked_instruments": len(self.last_seen_exchange_ts),
        }
