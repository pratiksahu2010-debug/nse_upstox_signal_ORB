"""Pre-open warm-up using the existing Upstox historical-candle client method.

The loader does not invent endpoints. It calls UpstoxClient.historical(), which
is already present in this repository. A symbol is not strategy-ready unless
the prior session levels and ten complete same-slot volume observations exist.
"""
from dataclasses import dataclass
from datetime import timedelta
import logging

import pandas as pd

from ..config import IST
from .config import FOUR_ENGINE_CONFIG
from .models import Candle, DailyLevels
from .indicators import previous_day_levels

log = logging.getLogger("four_engine.warmup")


@dataclass
class WarmupResult:
    instrument_key: str
    ready: bool
    history: list[Candle]
    levels: DailyLevels | None
    same_slot_volume: dict
    sessions_found: int
    reason: str = ""


def _to_candles(instrument_key: str, frame: pd.DataFrame) -> list[Candle]:
    if frame is None or frame.empty:
        return []
    result = []
    for raw_stamp, row in frame.sort_index().iterrows():
        stamp = pd.Timestamp(raw_stamp)
        stamp = stamp.tz_localize(IST) if stamp.tzinfo is None else stamp.tz_convert(IST)
        result.append(Candle(
            instrument_key=instrument_key, start=stamp.to_pydatetime(),
            open=float(row["open"]), high=float(row["high"]),
            low=float(row["low"]), close=float(row["close"]),
            volume=float(row["volume"]), complete=True, tick_count=0,
        ))
    return result


class WarmupLoader:
    def __init__(self, client, calendar=None):
        self.client = client
        self.calendar = calendar or (lambda day: day.weekday() < 5)

    def load(self, instrument_key: str, now):
        start = now.date() - timedelta(days=30)
        try:
            frame = self.client.historical(instrument_key, start, now.date(), interval=5)
        except Exception as exc:
            reason = f"historical_fetch_failed:{type(exc).__name__}"
            log.warning("four-engine warmup skipped key=%s reason=%s", instrument_key, reason)
            return WarmupResult(instrument_key, False, [], None, {}, 0, reason)

        candles = _to_candles(instrument_key, frame)
        sessions = sorted({c.start.date() for c in candles if self.calendar(c.start.date())})
        levels = previous_day_levels(candles, now.date())
        if levels is None:
            return WarmupResult(instrument_key, False, candles, None, {}, len(sessions),
                                "previous_session_levels_missing")

        # The RVOL denominator needs ten completed prior sessions at each
        # clock slot. Preserve each day's per-slot volume for the live builder.
        by_slot = {}
        for candle in candles:
            if candle.start.date() >= now.date():
                continue
            by_slot.setdefault(candle.start.time(), {})[candle.start.date()] = candle.volume
        same_slot = {
            slot: values for slot, values in by_slot.items()
            if len(values) >= FOUR_ENGINE_CONFIG.rvol_lookback_sessions
        }
        if len(sessions) < FOUR_ENGINE_CONFIG.warmup_sessions:
            return WarmupResult(instrument_key, False, candles, levels, same_slot,
                                len(sessions), "insufficient_historical_sessions")
        if not same_slot:
            return WarmupResult(instrument_key, False, candles, levels, same_slot,
                                len(sessions), "ten_session_same_slot_volume_missing")
        return WarmupResult(instrument_key, True, candles, levels, same_slot,
                            len(sessions), "")


def warmup_from_frame(instrument_key: str, frame: pd.DataFrame, now,
                      calendar=None) -> WarmupResult:
    """Create warm-up state from an already-fetched historical frame.

    This lets the redesign reuse the existing Engine historical cache rather
    than issuing a second 150-symbol history download.
    """
    is_trading_day = calendar or (lambda day: day.weekday() < 5)
    candles = _to_candles(instrument_key, frame)
    history = [c for c in candles if c.start.date() < now.date()
               and is_trading_day(c.start.date())]
    sessions = sorted({c.start.date() for c in history})
    levels = previous_day_levels(history, now.date())
    by_slot = {}
    for candle in history:
        by_slot.setdefault(candle.start.time(), {})[candle.start.date()] = candle.volume
    same_slot = {
        slot: values for slot, values in by_slot.items()
        if len(values) >= FOUR_ENGINE_CONFIG.rvol_lookback_sessions
    }
    reason = ""
    if levels is None:
        reason = "previous_session_levels_missing"
    elif len(sessions) < FOUR_ENGINE_CONFIG.warmup_sessions:
        reason = "insufficient_historical_sessions"
    elif not same_slot:
        reason = "ten_session_same_slot_volume_missing"
    return WarmupResult(
        instrument_key, not reason, history, levels, same_slot, len(sessions), reason
    )
