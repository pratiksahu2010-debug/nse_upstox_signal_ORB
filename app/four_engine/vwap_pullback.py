"""Engine 2: VWAP pullback with a two-candle trigger window."""
from .config import FOUR_ENGINE_CONFIG as C
from .filters import BOUNDARY_EPSILON, common_filter
from .models import EngineResult, StrategyContext, StrategySetup


def evaluate(ctx: StrategyContext, side: str) -> EngineResult:
    if not (C.vwap_pullback_start <= ctx.now.time() <= C.vwap_pullback_end):
        return EngineResult(rejection="outside_vwap_pullback_window")
    gate = common_filter(ctx, side, "vwap_pullback")
    if gate.rejection:
        return gate
    atr = ctx.snapshot.atr
    if ctx.snapshot.vwap_slope is None:
        return EngineResult(rejection="vwap_slope_unavailable")
    if side == "CALL":
        if ctx.snapshot.vwap_slope <= 0:
            return EngineResult(rejection="vwap_not_rising")
        if ctx.day_high < ctx.snapshot.vwap + C.pullback_trend_atr * atr - BOUNDARY_EPSILON:
            return EngineResult(rejection="trend_extension_not_reached")
        candidates = ctx.closed_today[-2:]
        pullback = next((bar for bar in reversed(candidates)
                         if abs(bar.low - ctx.snapshot.vwap) <= C.pullback_touch_atr * atr + BOUNDARY_EPSILON
                         and bar.close >= ctx.snapshot.vwap - C.pullback_close_tolerance_atr * atr - BOUNDARY_EPSILON), None)
        if pullback is None:
            return EngineResult(rejection="no_valid_vwap_pullback")
        trigger = pullback.high + C.pullback_trigger_atr * atr
        if ctx.price <= trigger + BOUNDARY_EPSILON:
            return EngineResult(rejection="pullback_trigger_not_broken")
        stop = pullback.low - C.pullback_stop_buffer_atr * atr
        if ctx.price - stop > C.pullback_max_stop_atr * atr + BOUNDARY_EPSILON:
            return EngineResult(rejection="pullback_stop_too_wide")
        room = ctx.previous_levels.previous_high - ctx.price
        if -BOUNDARY_EPSILON <= room <= C.breakout_room_atr * atr + BOUNDARY_EPSILON:
            return EngineResult(rejection="pdh_too_close_ahead")
        ref = pullback.high
    else:
        if ctx.snapshot.vwap_slope >= 0:
            return EngineResult(rejection="vwap_not_falling")
        if ctx.day_low > ctx.snapshot.vwap - C.pullback_trend_atr * atr + BOUNDARY_EPSILON:
            return EngineResult(rejection="trend_extension_not_reached")
        candidates = ctx.closed_today[-2:]
        pullback = next((bar for bar in reversed(candidates)
                         if abs(bar.high - ctx.snapshot.vwap) <= C.pullback_touch_atr * atr + BOUNDARY_EPSILON
                         and bar.close <= ctx.snapshot.vwap + C.pullback_close_tolerance_atr * atr + BOUNDARY_EPSILON), None)
        if pullback is None:
            return EngineResult(rejection="no_valid_vwap_pullback")
        trigger = pullback.low - C.pullback_trigger_atr * atr
        if ctx.price >= trigger - BOUNDARY_EPSILON:
            return EngineResult(rejection="pullback_trigger_not_broken")
        stop = pullback.high + C.pullback_stop_buffer_atr * atr
        if stop - ctx.price > C.pullback_max_stop_atr * atr + BOUNDARY_EPSILON:
            return EngineResult(rejection="pullback_stop_too_wide")
        room = ctx.price - ctx.previous_levels.previous_low
        if -BOUNDARY_EPSILON <= room <= C.breakout_room_atr * atr + BOUNDARY_EPSILON:
            return EngineResult(rejection="pdl_too_close_ahead")
        ref = pullback.low

    return EngineResult(setup=StrategySetup(
        "vwap_pullback", ctx.symbol, side, ctx.price, stop, ref, ctx.now,
        ["vwap_pullback_resume", "common_filters_passed"],
        {"pullback_candle": pullback.start.isoformat()},
    ))
