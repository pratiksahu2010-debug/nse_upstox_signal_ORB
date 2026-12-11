"""Exchange-time 5-minute candle builder with cumulative-volume deltas.

A reconnect or detected time gap marks the affected candle incomplete. A
consumer must backfill incomplete buckets from the existing REST candle client
before those candles are eligible for strategy calculations.
"""
from datetime import datetime, timedelta
from typing import Callable, Optional

import pandas as pd

from ..config import IST
from .config import FOUR_ENGINE_CONFIG
from .models import Candle, Tick


class CandleBuilder:
    def __init__(self, instrument_key: str, trading_day_check: Optional[Callable] = None):
        self.instrument_key = instrument_key
        self.trading_day_check = trading_day_check or (lambda day: day.weekday() < 5)
        self.current: Optional[Candle] = None
        self.closed: dict[datetime, Candle] = {}
        self.incomplete_buckets: set[datetime] = set()
        self.last_exchange_ts_ms = 0
        self.last_cumulative_volume: Optional[int] = None
        self.session_date = None
        self.gap_pending = False
        self.rejected = {"preopen": 0, "outside_session": 0, "holiday": 0,
                         "duplicate_or_out_of_order": 0, "invalid_price": 0,
                         "missing_volume": 0}

    def _bucket(self, stamp: datetime) -> datetime:
        local = stamp.astimezone(IST)
        minutes = (local.hour * 60 + local.minute) - (
            FOUR_ENGINE_CONFIG.session_start.hour * 60
            + FOUR_ENGINE_CONFIG.session_start.minute
        )
        width = FOUR_ENGINE_CONFIG.candle_minutes
        bucket_minutes = (minutes // width) * width
        return local.replace(
            hour=FOUR_ENGINE_CONFIG.session_start.hour,
            minute=FOUR_ENGINE_CONFIG.session_start.minute,
            second=0, microsecond=0,
        ) + timedelta(minutes=bucket_minutes)

    def mark_feed_gap(self, reason: str = "websocket_reconnect"):
        self.gap_pending = True
        if self.current is not None:
            self.current.complete = False
            self.current.incomplete_reason = reason
            self.incomplete_buckets.add(self.current.start)

    def on_tick(self, tick: Tick) -> Optional[Candle]:
        if tick.instrument_key != self.instrument_key:
            return None
        stamp = tick.exchange_time.astimezone(IST)
        if not self.trading_day_check(stamp.date()):
            self.rejected["holiday"] += 1
            return None
        if stamp.time() < FOUR_ENGINE_CONFIG.session_start:
            self.rejected["preopen"] += 1
            return None
        if stamp.time() >= FOUR_ENGINE_CONFIG.session_end:
            self.rejected["outside_session"] += 1
            return None
        if tick.exchange_ts_ms <= self.last_exchange_ts_ms:
            self.rejected["duplicate_or_out_of_order"] += 1
            return None
        if tick.ltp <= 0:
            self.rejected["invalid_price"] += 1
            return None

        day = stamp.date()
        if self.session_date != day:
            self.session_date = day
            self.last_cumulative_volume = None
            self.last_exchange_ts_ms = 0
            self.current = None
            self.gap_pending = False

        bucket = self._bucket(stamp)
        cumulative = tick.cumulative_volume
        if cumulative is None or cumulative < 0:
            self.rejected["missing_volume"] += 1
            volume_delta = 0.0
            volume_problem = "missing_cumulative_volume"
        elif self.last_cumulative_volume is None:
            volume_delta = float(cumulative)
            volume_problem = None
        elif cumulative < self.last_cumulative_volume:
            volume_delta = 0.0
            volume_problem = "cumulative_volume_reset"
        else:
            volume_delta = float(cumulative - self.last_cumulative_volume)
            volume_problem = None

        completed = None
        if self.current is None:
            self.current = Candle(
                instrument_key=self.instrument_key, start=bucket,
                open=tick.ltp, high=tick.ltp, low=tick.ltp, close=tick.ltp,
                volume=volume_delta, complete=False,
                incomplete_reason=("feed_gap" if self.gap_pending else volume_problem),
                tick_count=1, last_exchange_ts_ms=tick.exchange_ts_ms,
                cumulative_volume=cumulative,
            )
            if self.gap_pending:
                self.incomplete_buckets.add(bucket)
        elif bucket == self.current.start:
            self.current.high = max(self.current.high, tick.ltp)
            self.current.low = min(self.current.low, tick.ltp)
            self.current.close = tick.ltp
            self.current.volume += volume_delta
            self.current.tick_count += 1
            self.current.last_exchange_ts_ms = tick.exchange_ts_ms
            self.current.cumulative_volume = cumulative
            if volume_problem:
                self.current.complete = False
                self.current.incomplete_reason = volume_problem
                self.incomplete_buckets.add(bucket)
        elif bucket > self.current.start:
            previous = self.current
            expected_next = previous.start + timedelta(minutes=FOUR_ENGINE_CONFIG.candle_minutes)
            if bucket == expected_next and not self.gap_pending and not previous.incomplete_reason:
                previous.complete = True
                previous.incomplete_reason = None
                self.closed[previous.start] = previous
                completed = previous
            else:
                previous.complete = False
                previous.incomplete_reason = previous.incomplete_reason or "missing_ticks_or_gap"
                self.incomplete_buckets.add(previous.start)
                missing = expected_next
                while missing < bucket:
                    self.incomplete_buckets.add(missing)
                    missing += timedelta(minutes=FOUR_ENGINE_CONFIG.candle_minutes)
            self.current = Candle(
                instrument_key=self.instrument_key, start=bucket,
                open=tick.ltp, high=tick.ltp, low=tick.ltp, close=tick.ltp,
                volume=volume_delta, complete=False,
                incomplete_reason=("feed_gap" if self.gap_pending else volume_problem),
                tick_count=1, last_exchange_ts_ms=tick.exchange_ts_ms,
                cumulative_volume=cumulative,
            )
            if self.gap_pending:
                self.incomplete_buckets.add(bucket)

        self.last_exchange_ts_ms = tick.exchange_ts_ms
        if cumulative is not None:
            self.last_cumulative_volume = cumulative
        self.gap_pending = False
        return completed


    def seed_closed(self, frame: pd.DataFrame, through: Optional[datetime] = None) -> int:
        """Seed completed REST candles during startup/recovery.

        When through is supplied, only candles whose full five-minute interval
        ended at or before that exchange-time boundary are accepted.
        """
        if frame is None or frame.empty:
            return 0
        seeded = 0
        for raw_stamp, row in frame.sort_index().iterrows():
            stamp = pd.Timestamp(raw_stamp)
            stamp = stamp.tz_localize(IST) if stamp.tzinfo is None else stamp.tz_convert(IST)
            start = stamp.to_pydatetime()
            if through is not None and start + timedelta(minutes=FOUR_ENGINE_CONFIG.candle_minutes) > through:
                continue
            if start.time() < FOUR_ENGINE_CONFIG.session_start or start.time() >= FOUR_ENGINE_CONFIG.session_end:
                continue
            candle = Candle(
                instrument_key=self.instrument_key, start=start,
                open=float(row["open"]), high=float(row["high"]),
                low=float(row["low"]), close=float(row["close"]),
                volume=float(row["volume"]), complete=True, tick_count=0,
            )
            self.closed[start] = candle
            self.incomplete_buckets.discard(start)
            seeded += 1
        today_rows = [c for c in self.closed.values()
                      if through is not None and c.start.date() == through.astimezone(IST).date()]
        if today_rows:
            self.session_date = today_rows[0].start.date()
            self.last_cumulative_volume = int(sum(c.volume for c in today_rows))
        return seeded

    def backfill(self, frame: pd.DataFrame) -> int:
        """Replace incomplete buckets with REST candles; return repaired count.

        Expected index is candle-start time in IST, with OHLCV columns. The
        caller is responsible for fetching from the broker's existing REST
        candle interface and verifying that the response is complete.
        """
        if frame is None or frame.empty:
            return 0
        repaired = 0
        for raw_stamp, row in frame.iterrows():
            stamp = pd.Timestamp(raw_stamp)
            stamp = stamp.tz_localize(IST) if stamp.tzinfo is None else stamp.tz_convert(IST)
            start = stamp.to_pydatetime()
            if start not in self.incomplete_buckets:
                continue
            candle = Candle(
                instrument_key=self.instrument_key, start=start,
                open=float(row["open"]), high=float(row["high"]),
                low=float(row["low"]), close=float(row["close"]),
                volume=float(row["volume"]), complete=True,
                tick_count=0, incomplete_reason=None,
            )
            self.closed[start] = candle
            self.incomplete_buckets.discard(start)
            if self.current is not None and self.current.start == start:
                self.current = None
            repaired += 1
        return repaired

    def closed_candles(self) -> list[Candle]:
        return [self.closed[key] for key in sorted(self.closed)
                if self.closed[key].complete and key not in self.incomplete_buckets]

    def current_candle(self) -> Optional[Candle]:
        return self.current

    def diagnostics(self) -> dict:
        return {
            "instrument_key": self.instrument_key,
            "closed_candles": len(self.closed),
            "incomplete_buckets": len(self.incomplete_buckets),
            "current_candle": self.current.start.isoformat() if self.current else None,
            "feed_gap_pending": self.gap_pending,
            "rejected": dict(self.rejected),
        }
