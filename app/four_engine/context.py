"""Build one live strategy context per configured universe instrument."""
from collections import Counter

from .indicators import build_snapshot, same_slot_volume_baseline, session_vwap_series
from .models import StrategyContext


class ContextFactory:
    def __init__(self, universe, warmups, builders):
        self.universe = universe
        self.warmups = warmups
        self.builders = builders
        self.skipped = Counter()
        self._infos = {item.symbol: item for item in universe.normal}
        self._last_context_count = 0

    def _build_one(self, info, now, nifty_reference=None):
        warmup = self.warmups.get(info.key)
        builder = self.builders.get(info.key)
        if warmup is None or not warmup.ready:
            self.skipped[warmup.reason if warmup else "warmup_missing"] += 1
            return None
        if builder is None or builder.current_candle() is None:
            self.skipped["live_current_candle_missing"] += 1
            return None

        current = builder.current_candle()
        closed = builder.closed_candles()
        history_by_start = {c.start: c for c in warmup.history}
        history_by_start.update({c.start: c for c in closed})
        history = [history_by_start[key] for key in sorted(history_by_start)]
        levels = warmup.levels
        if levels is None:
            self.skipped["previous_day_levels_missing"] += 1
            return None

        today_closed = [c for c in closed if c.start.date() == now.date()]
        day_rows = sorted(today_closed + [current], key=lambda c: c.start)
        if not day_rows:
            self.skipped["today_candles_missing"] += 1
            return None
        day_open = day_rows[0].open
        day_high = max(c.high for c in day_rows)
        day_low = min(c.low for c in day_rows)
        elapsed = max(0.0, (now - current.start).total_seconds())
        baseline = same_slot_volume_baseline(history, current.start.time())
        vwap_history = session_vwap_series(today_closed)
        snapshot = build_snapshot(
            history, current, elapsed, levels, baseline, vwap_history
        )
        if snapshot is None:
            self.skipped["indicator_warmup_incomplete"] += 1
            return None

        nifty_vwap = nifty_price = relative_strength = None
        if not info.is_index and nifty_reference:
            nifty_vwap = nifty_reference.get("vwap")
            nifty_price = nifty_reference.get("price")
            nifty_previous_close = nifty_reference.get("previous_close")
            if levels.previous_close > 0 and nifty_previous_close and nifty_previous_close > 0:
                stock_change = (current.close / levels.previous_close - 1.0) * 100.0
                nifty_change = (nifty_price / nifty_previous_close - 1.0) * 100.0
                relative_strength = stock_change - nifty_change

        first_candle = next(
            (c for c in today_closed
             if c.start.time().hour == 9 and c.start.time().minute == 15),
            None,
        )
        return StrategyContext(
            symbol=info.symbol, instrument_key=info.key, is_index=bool(info.is_index),
            now=now, price=current.close, current_open=current.open,
            current_high=current.high, current_low=current.low,
            current_volume=current.volume, elapsed_seconds=elapsed,
            snapshot=snapshot, closed_today=today_closed, history=history,
            day_open=day_open, day_high=day_high, day_low=day_low,
            nifty_vwap=nifty_vwap, nifty_future_price=nifty_price,
            relative_strength_pct=relative_strength, previous_levels=levels,
            first_candle=first_candle,
        )

    def build_all(self, now, fresh_keys=None):
        """Build NIFTY first; only use its future context when its quote is fresh."""
        contexts = {}
        nifty_info = self._infos.get("NIFTY")
        nifty_context = None
        if nifty_info and (fresh_keys is None or nifty_info.key in fresh_keys):
            nifty_context = self._build_one(nifty_info, now)
        nifty_reference = None
        if nifty_context is not None:
            nifty_reference = {
                "price": nifty_context.price,
                "vwap": nifty_context.snapshot.vwap,
                "previous_close": nifty_context.previous_levels.previous_close,
            }
            contexts["NIFTY"] = nifty_context

        for info in self.universe.normal:
            if info.symbol == "NIFTY":
                continue
            if fresh_keys is not None and info.key not in fresh_keys:
                continue
            context = self._build_one(info, now, nifty_reference)
            if context is not None:
                contexts[info.symbol] = context
        self._last_context_count = len(contexts)
        return contexts

    def diagnostics(self):
        return {
            "skipped": dict(self.skipped),
            "contexts_ready_last_call": self._last_context_count,
            "configured_symbols": len(self._infos),
        }
