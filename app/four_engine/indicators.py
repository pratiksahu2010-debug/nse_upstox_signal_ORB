"""Only the indicators and levels specified by the four-engine master prompt."""
from collections import defaultdict
from datetime import date
import math
from typing import Iterable, Optional

from .config import FOUR_ENGINE_CONFIG
from .models import Candle, DailyLevels, IndicatorSnapshot


def _valid_candle(candle: Candle) -> bool:
    values = (candle.open, candle.high, candle.low, candle.close, candle.volume)
    return candle.complete and all(math.isfinite(float(x)) for x in values) and candle.volume >= 0


def session_vwap(candles: Iterable[Candle], current: Optional[Candle] = None) -> Optional[float]:
    rows = list(candles)
    if current is not None:
        rows.append(current)
    if not rows:
        return None
    day = rows[-1].start.date()
    pv = volume = 0.0
    for candle in rows:
        if candle.start.date() != day:
            continue
        if not _valid_candle(candle) and candle is not current:
            continue
        typical = (candle.high + candle.low + candle.close) / 3.0
        pv += typical * max(0.0, candle.volume)
        volume += max(0.0, candle.volume)
    if volume <= 0:
        return None
    return pv / volume


def session_vwap_series(candles: Iterable[Candle]) -> list[float]:
    rows = [c for c in candles if _valid_candle(c)]
    if not rows:
        return []
    day = rows[-1].start.date()
    pv = volume = 0.0
    values = []
    for candle in rows:
        if candle.start.date() != day:
            continue
        typical = (candle.high + candle.low + candle.close) / 3.0
        pv += typical * candle.volume
        volume += candle.volume
        if volume > 0:
            values.append(pv / volume)
    return values


def true_ranges(candles: Iterable[Candle]) -> list[float]:
    rows = [c for c in candles if _valid_candle(c)]
    out = []
    previous_close = None
    for candle in rows:
        tr = candle.high - candle.low
        if previous_close is not None:
            tr = max(tr, abs(candle.high - previous_close), abs(candle.low - previous_close))
        out.append(max(0.0, tr))
        previous_close = candle.close
    return out


def wilder_atr(candles: Iterable[Candle], period: int = None) -> Optional[float]:
    n = max(1, int(period or FOUR_ENGINE_CONFIG.atr_period))
    values = true_ranges(candles)
    if len(values) < n:
        return None
    value = sum(values[:n]) / n
    for tr in values[n:]:
        value = ((n - 1) * value + tr) / n
    return value if math.isfinite(value) and value > 0 else None


def same_slot_volume_baseline(history: Iterable[Candle], slot_start) -> Optional[float]:
    by_day = {}
    for candle in history:
        if not _valid_candle(candle):
            continue
        if candle.start.time() == slot_start:
            by_day[candle.start.date()] = candle.volume
    days = sorted(by_day)[-FOUR_ENGINE_CONFIG.rvol_lookback_sessions:]
    if len(days) < FOUR_ENGINE_CONFIG.rvol_lookback_sessions:
        return None
    values = [by_day[day] for day in days]
    return sum(values) / len(values) if values else None


def relative_volume(current_volume: float, baseline: Optional[float], elapsed_seconds: float) -> Optional[float]:
    if baseline is None or baseline <= 0:
        return None
    elapsed = max(float(elapsed_seconds), 60.0)
    denominator = baseline * elapsed / 300.0
    if denominator <= 0:
        return None
    return float(current_volume) / denominator


def previous_day_levels(history: Iterable[Candle], current_day: date) -> Optional[DailyLevels]:
    by_day = defaultdict(list)
    for candle in history:
        if _valid_candle(candle) and candle.start.date() < current_day:
            by_day[candle.start.date()].append(candle)
    if not by_day:
        return None
    prior_day = max(by_day)
    rows = sorted(by_day[prior_day], key=lambda candle: candle.start)
    return DailyLevels(
        previous_day=prior_day,
        previous_high=max(c.high for c in rows),
        previous_low=min(c.low for c in rows),
        previous_close=rows[-1].close,
    )


def build_snapshot(history: Iterable[Candle], current: Candle,
                   elapsed_seconds: float, previous_levels: DailyLevels,
                   same_slot_average: Optional[float],
                   vwap_history: Iterable[float] = ()) -> Optional[IndicatorSnapshot]:
    closed = [c for c in history if _valid_candle(c)]
    atr = wilder_atr(closed)
    vwap = session_vwap(closed, current)
    if atr is None or vwap is None or previous_levels is None:
        return None
    rvol = relative_volume(current.volume, same_slot_average, elapsed_seconds)
    vwap_values = list(vwap_history)
    slope = (vwap - vwap_values[-3]) if len(vwap_values) >= 3 else None
    return IndicatorSnapshot(
        timestamp=current.start, price=current.close, vwap=vwap, atr=atr,
        rvol=rvol if rvol is not None else 0.0,
        pdh=previous_levels.previous_high, pdl=previous_levels.previous_low,
        previous_close=previous_levels.previous_close, vwap_slope=slope,
        atr_ready=atr is not None, rvol_ready=rvol is not None,
        source_complete=current.incomplete_reason is None,
    )
