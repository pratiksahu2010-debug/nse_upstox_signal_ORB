"""Engine 1: 09:30-10:30 opening-range breakout."""
from datetime import time

from .config import FOUR_ENGINE_CONFIG as C
from .filters import BOUNDARY_EPSILON, common_filter
from .models import EngineResult, StrategyContext, StrategySetup


def opening_range(ctx: StrategyContext):
    bars = [
        bar for bar in ctx.closed_today
        if time(9, 15) <= bar.start.time() < time(9, 30) and bar.complete
    ]
    if len(bars) != C.orb_minutes // C.candle_minutes:
        return None
    return max(bar.high for bar in bars), min(bar.low for bar in bars)


def evaluate(ctx: StrategyContext, side: str) -> EngineResult:
    if not (C.orb_start <= ctx.now.time() <= C.orb_end):
        return EngineResult(rejection="outside_orb_window")
    levels = opening_range(ctx)
    if levels is None:
        return EngineResult(rejection="opening_range_not_complete")
    high, low = levels
    atr = ctx.snapshot.atr
    if high - low > C.orb_max_height_atr * atr + BOUNDARY_EPSILON:
        return EngineResult(rejection="opening_range_too_wide")
    gate = common_filter(ctx, side, "orb")
    if gate.rejection:
        return gate

    if side == "CALL":
        extension = ctx.price - high
        if extension < C.orb_break_min_atr * atr - BOUNDARY_EPSILON:
            return EngineResult(rejection="not_above_or_high_buffer")
        if extension > C.orb_call_max_extension_atr * atr + BOUNDARY_EPSILON:
            return EngineResult(rejection="orb_call_chase_limit")
        room = ctx.previous_levels.previous_high - ctx.price
        if -BOUNDARY_EPSILON <= room <= C.breakout_room_atr * atr + BOUNDARY_EPSILON:
            return EngineResult(rejection="pdh_too_close_ahead")
        stop = ctx.price - C.call_exit[0] * atr
        ref = high
    else:
        extension = low - ctx.price
        if extension < C.orb_break_min_atr * atr - BOUNDARY_EPSILON:
            return EngineResult(rejection="not_below_or_low_buffer")
        if extension > C.orb_put_max_extension_atr * atr + BOUNDARY_EPSILON:
            return EngineResult(rejection="orb_put_chase_limit")
        room = ctx.price - ctx.previous_levels.previous_low
        if -BOUNDARY_EPSILON <= room <= C.breakout_room_atr * atr + BOUNDARY_EPSILON:
            return EngineResult(rejection="pdl_too_close_ahead")
        stop = ctx.price + C.put_exit[0] * atr
        ref = low

    return EngineResult(setup=StrategySetup(
        "orb", ctx.symbol, side, ctx.price, stop, ref, ctx.now,
        ["opening_range_break", "common_filters_passed"],
        {"opening_range_high": high, "opening_range_low": low},
    ))
