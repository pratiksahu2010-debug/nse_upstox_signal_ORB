"""Tick-based partial exits, ATR trailing, time stops and level invalidation."""
from dataclasses import dataclass
from .config import FOUR_ENGINE_CONFIG as C
from .models import ActiveSignal, StrategySetup


@dataclass(frozen=True)
class ExitEvent:
    event: str
    price: float
    fraction: float
    reason: str
    final: bool = False


def create_active_signal(signal_id: str, setup: StrategySetup, atr: float) -> ActiveSignal:
    if atr <= 0:
        raise ValueError("ATR must be positive")
    side_sign = 1 if setup.side == "CALL" else -1
    exits = C.call_exit if side_sign > 0 else C.put_exit
    target = setup.trigger_price + side_sign * exits[1] * atr
    return ActiveSignal(
        signal_id=signal_id, engine=setup.engine, symbol=setup.symbol,
        side=setup.side, entry=setup.trigger_price, stop=setup.stop_price,
        target_one=target, atr_at_entry=atr, entry_time=setup.created_at,
        best_price=setup.trigger_price,
        metadata={
            "reference_level": setup.reference_level,
            "target_one_fraction": C.target_one_fraction,
            "max_favourable_atr": 0.0,
            "trail_atr": exits[2],
            "time_stop_candles": exits[3],
            "target_one_multiple": exits[1],
        },
    )


class ExitManager:
    def on_tick(self, signal: ActiveSignal, price: float, now) -> list[ExitEvent]:
        if signal.status != "OPEN":
            return []
        side_sign = 1 if signal.side == "CALL" else -1
        signal.metadata["last_price"] = float(price)
        remaining = float(signal.quantity_remaining_fraction)
        if now.time() >= C.force_exit:
            signal.status = "CLOSED"
            return [ExitEvent("FINAL_EXIT", price, remaining, "FORCE_EXIT_15_15", True)]

        if side_sign > 0:
            signal.best_price = max(signal.best_price, price)
            favourable = signal.best_price - signal.entry
            stop_hit = price <= signal.stop
            target_hit = price >= signal.target_one
        else:
            signal.best_price = min(signal.best_price, price)
            favourable = signal.entry - signal.best_price
            stop_hit = price >= signal.stop
            target_hit = price <= signal.target_one

        signal.metadata["max_favourable_atr"] = max(
            float(signal.metadata.get("max_favourable_atr", 0.0)),
            max(0.0, favourable / signal.atr_at_entry),
        )

        if not signal.target_one_hit:
            if stop_hit:
                signal.status = "CLOSED"
                return [ExitEvent("STOP_LOSS", price, remaining, "STOP_LOSS", True)]
            if target_hit:
                signal.target_one_hit = True
                booked = min(C.target_one_fraction, remaining)
                signal.quantity_remaining_fraction = max(0.0, remaining - booked)
                signal.stop = signal.entry
                return [ExitEvent("TARGET_ONE", signal.target_one, booked, "TARGET_ONE_50_PERCENT", False)]
            return []

        # After T1, trail from the best price since entry and never loosen the
        # breakeven stop. The stop is evaluated against every fresh cache sample.
        trail_distance = float(signal.metadata["trail_atr"]) * signal.atr_at_entry
        if side_sign > 0:
            signal.stop = max(signal.stop, signal.best_price - trail_distance)
            trail_hit = price <= signal.stop
        else:
            signal.stop = min(signal.stop, signal.best_price + trail_distance)
            trail_hit = price >= signal.stop
        if trail_hit:
            signal.status = "CLOSED"
            return [ExitEvent("FINAL_EXIT", price, signal.quantity_remaining_fraction,
                              "TRAIL_OR_BREAKEVEN_STOP", True)]
        return []

    def on_bar_close(self, signal: ActiveSignal, close: float, vwap: float, now):
        if signal.status != "OPEN":
            return None
        signal.bars_held += 1
        side_sign = 1 if signal.side == "CALL" else -1
        ref = signal.metadata.get("reference_level")
        if signal.engine == "vwap_pullback":
            invalid = close < vwap - 0.2 * signal.atr_at_entry if side_sign > 0 else close > vwap + 0.2 * signal.atr_at_entry
        elif ref is not None:
            invalid = close < ref if side_sign > 0 else close > ref
        else:
            invalid = False
        if invalid:
            signal.status = "CLOSED"
            return ExitEvent("FINAL_EXIT", close, signal.quantity_remaining_fraction,
                             "BROKEN_LEVEL_CANDLE_CLOSE", True)

        time_limit = int(signal.metadata["time_stop_candles"])
        if (signal.bars_held >= time_limit
                and float(signal.metadata.get("max_favourable_atr", 0.0)) < 0.5):
            signal.status = "CLOSED"
            return ExitEvent("FINAL_EXIT", close, signal.quantity_remaining_fraction,
                             "TIME_STOP_NO_0_5_ATR_PROGRESS", True)
        return None
