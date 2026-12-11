from datetime import datetime, timedelta

import pytest

from app.config import IST
from app.four_engine.config import FOUR_ENGINE_CONFIG as C
from app.four_engine.exits import ExitManager, create_active_signal
from app.four_engine.filters import common_filter
from app.four_engine.gap_go import evaluate as evaluate_gap_go
from app.four_engine.models import (
    Candle, DailyLevels, IndicatorSnapshot, StrategyContext, StrategySetup,
)
from app.four_engine.option_selector import (
    OptionSelector, fresh_index_spot_price, option_strike_reference,
)
from app.four_engine.orb import evaluate as evaluate_orb
from app.four_engine.pdh_pdl import evaluate as evaluate_pdh_pdl
from app.four_engine.persistence import ConditionPersistence
from app.four_engine.risk import RiskBook
from app.four_engine.storage import MemoryFourEngineStateStore
from app.four_engine.vwap_pullback import evaluate as evaluate_vwap_pullback


def _bar(h, o, hi, lo, close, volume=1000):
    return Candle("K", datetime(2026, 12, 10, 9, 15, tzinfo=IST) + timedelta(minutes=5*h),
                  o, hi, lo, close, volume, True)


def _ctx(side="CALL", engine="orb", **overrides):
    now = datetime(2026, 12, 10, 9, 30, tzinfo=IST)
    price = 102.5 if side == "CALL" else 98.5
    vwap = 101.0 if side == "CALL" else 99.5
    slope = 1.0 if side == "CALL" else -1.0
    rvol = 1.6 if side == "CALL" else 1.4
    closed = [
        _bar(0, 100, 101.5, 100, 101),
        _bar(1, 101, 102, 100.5, 101.5),
        _bar(2, 101.5, 102, 99.5, 100.5),
    ]
    snapshot = IndicatorSnapshot(
        timestamp=now, price=price, vwap=vwap, atr=2.0, rvol=rvol,
        pdh=110.0, pdl=90.0, previous_close=100.0, vwap_slope=slope,
        atr_ready=True, rvol_ready=True, source_complete=True,
    )
    values = dict(
        symbol="NIFTY", instrument_key="NSE_FO|NIFTY", is_index=True,
        now=now, price=price, current_open=(101.0 if side == "CALL" else 100.0),
        current_high=price, current_low=price, current_volume=1000.0,
        elapsed_seconds=120.0, snapshot=snapshot, closed_today=closed,
        history=closed, day_open=100.0, day_high=103.0, day_low=97.0,
        nifty_vwap=None, nifty_future_price=None, relative_strength_pct=None,
        previous_levels=DailyLevels(now.date()-timedelta(days=1), 110, 90, 100),
        first_candle=None,
    )
    values.update(overrides)
    return StrategyContext(**values)


def test_orb_call_and_put_boundaries():
    call = evaluate_orb(_ctx("CALL"), "CALL")
    put = evaluate_orb(_ctx("PUT"), "PUT")
    assert call.setup is not None
    assert call.setup.engine == "orb"
    assert call.setup.stop_price == pytest.approx(100.5)
    assert put.setup is not None
    assert put.setup.stop_price == pytest.approx(100.5)


def test_orb_rejects_too_wide_opening_range():
    ctx = _ctx("CALL")
    ctx.closed_today[0].low = 90.0
    result = evaluate_orb(ctx, "CALL")
    assert result.rejection == "opening_range_too_wide"


def test_pdh_pdl_breakout_call_and_put():
    call = _ctx(
        "CALL", now=datetime(2026, 12, 10, 10, 0, tzinfo=IST),
        price=105.4, current_open=104.1,
        snapshot=IndicatorSnapshot(
            datetime(2026,12,10,10,0,tzinfo=IST),105.4,103.0,2.0,1.6,
            105.0,90.0,100.0,0.5,True,True,True),
        day_open=104.0,
        closed_today=[_bar(0,104,104.9,103.8,104.8)],
        previous_levels=DailyLevels(datetime(2026,12,9).date(),105,90,100),
    )
    put = _ctx(
        "PUT", now=datetime(2026, 12, 10, 10, 0, tzinfo=IST),
        price=89.6, current_open=90.9,
        snapshot=IndicatorSnapshot(
            datetime(2026,12,10,10,0,tzinfo=IST),89.6,92.0,2.0,1.4,
            110.0,90.0,100.0,-0.5,True,True,True),
        day_open=96.0,
        closed_today=[_bar(0,96,97,90.1,90.2)],
        previous_levels=DailyLevels(datetime(2026,12,9).date(),110,90,100),
    )
    assert evaluate_pdh_pdl(call, "CALL").setup is not None
    assert evaluate_pdh_pdl(put, "PUT").setup is not None


def test_gap_go_call_and_put():
    first_call = Candle("K", datetime(2026,12,10,9,15,tzinfo=IST),
                        101,102,100.9,101.8,1000,True)
    call = _ctx(
        "CALL", now=datetime(2026,12,10,9,25,tzinfo=IST),
        price=102.3, current_open=101.0, day_open=101.0,
        day_low=100.1,
        snapshot=IndicatorSnapshot(
            datetime(2026,12,10,9,25,tzinfo=IST),102.3,101.5,2.0,1.6,
            110,90,100,0.5,True,True,True),
        first_candle=first_call,
    )
    first_put = Candle("K", datetime(2026,12,10,9,15,tzinfo=IST),
                       99,99.1,98.0,98.2,1000,True)
    put = _ctx(
        "PUT", now=datetime(2026,12,10,9,25,tzinfo=IST),
        price=97.7, current_open=99.0, day_open=99.0,
        day_high=99.9,
        snapshot=IndicatorSnapshot(
            datetime(2026,12,10,9,25,tzinfo=IST),97.7,98.5,2.0,1.4,
            110,90,100,-0.5,True,True,True),
        first_candle=first_put,
    )
    assert evaluate_gap_go(call, "CALL").setup is not None
    assert evaluate_gap_go(put, "PUT").setup is not None


def test_vwap_pullback_call_and_put():
    call_bar = Candle("K", datetime(2026,12,10,10,0,tzinfo=IST),
                      100.6,100.8,100.3,100.5,1000,True)
    call = _ctx(
        "CALL", now=datetime(2026,12,10,10,5,tzinfo=IST),
        price=101.0, current_open=100.5, day_high=103.1,
        snapshot=IndicatorSnapshot(
            datetime(2026,12,10,10,5,tzinfo=IST),101.0,100.0,2.0,1.6,
            110,90,100,0.2,True,True,True),
        closed_today=[call_bar],
    )
    put_bar = Candle("K", datetime(2026,12,10,10,0,tzinfo=IST),
                     99.4,99.7,99.2,99.5,1000,True)
    put = _ctx(
        "PUT", now=datetime(2026,12,10,10,5,tzinfo=IST),
        price=99.0, current_open=99.4, day_low=96.9,
        snapshot=IndicatorSnapshot(
            datetime(2026,12,10,10,5,tzinfo=IST),99.0,100.0,2.0,1.4,
            110,90,100,-0.2,True,True,True),
        closed_today=[put_bar],
    )
    assert evaluate_vwap_pullback(call, "CALL").setup is not None
    assert evaluate_vwap_pullback(put, "PUT").setup is not None


def test_three_second_condition_persistence_resets_on_false():
    gate = ConditionPersistence(duration_seconds=3.0)
    key = ("orb", "NIFTY", "CALL")
    assert gate.observe(key, True, 10.0) is False
    assert gate.observe(key, True, 12.9) is False
    assert gate.observe(key, False, 13.0) is False
    assert gate.observe(key, True, 14.0) is False
    assert gate.observe(key, True, 17.0) is True


def test_risk_book_persists_active_and_cooldown_state():
    store = MemoryFourEngineStateStore()
    now = datetime(2026,12,10,10,0,tzinfo=IST)
    setup = StrategySetup("orb","NIFTY","CALL",100,98,99,now)
    book = RiskBook(store)
    assert book.can_open(setup, now, 1.0) is None
    assert book.record_open(setup,"sig-1",now,{"entry":100})
    restored = RiskBook(store)
    assert "NIFTY" in restored.active_signals()
    assert restored.can_open(setup, now, 1.0) == "symbol_already_has_active_signal"
    assert restored.record_exit("NIFTY","CALL",now,"STOP_LOSS")
    later = now + timedelta(minutes=5)
    assert restored.can_open(setup,later,1.0) == "same_direction_cooldown_active"


def test_four_stop_losses_block_new_signals_for_day():
    book = RiskBook()
    now = datetime(2026,12,10,10,0,tzinfo=IST)
    for i in range(C.max_stop_losses_per_day):
        setup = StrategySetup("orb",f"SYM{i}","CALL",100,98,99,now)
        assert book.record_open(setup,f"id-{i}",now,{})
        assert book.record_exit(f"SYM{i}","CALL",now,"STOP_LOSS")
    next_setup = StrategySetup("orb","NEXT","CALL",100,98,99,now)
    assert book.can_open(next_setup,now,1.0) == "daily_stop_loss_limit_reached"


def test_exit_manager_partial_target_trailing_and_time_stop():
    now = datetime(2026,12,10,10,0,tzinfo=IST)
    setup = StrategySetup("orb","NIFTY","CALL",100,98,99,now)
    signal = create_active_signal("s1",setup,2.0)
    manager = ExitManager()
    first = manager.on_tick(signal,103.0,now)
    assert first[0].event == "TARGET_ONE"
    assert first[0].fraction == pytest.approx(0.5)
    assert signal.stop == 100.0
    manager.on_tick(signal,105.0,now)
    assert signal.stop == pytest.approx(103.0)
    final = manager.on_tick(signal,103.0,now)
    assert final[0].final is True
    assert final[0].reason == "TRAIL_OR_BREAKEVEN_STOP"

    weak = create_active_signal("s2",setup,2.0)
    event = None
    for i in range(3):
        event = manager.on_bar_close(weak,100.1,99.0,now+timedelta(minutes=5*(i+1)))
    assert event.reason == "TIME_STOP_NO_0_5_ATR_PROGRESS"


class Contract:
    def __init__(self, key, strike, otype, expiry):
        self.key=key; self.strike=strike; self.otype=otype
        self.expiry=expiry; self.tsym=key


def test_option_selector_prefers_atm_and_enforces_spread():
    expiry = datetime(2026,12,31,tzinfo=IST)
    contracts = [
        Contract("ATM",100,"CE",expiry),
        Contract("ITM",95,"CE",expiry),
    ]
    now = 1_800_000_000.0
    quotes = {
        "ATM":{"bid":10.0,"ask":10.05,"exchange_ts_ms":int(now*1000)},
        "ITM":{"bid":12.0,"ask":12.05,"exchange_ts_ms":int(now*1000)},
    }
    selection, reason = OptionSelector().select(
        contracts,"CALL",100,True,lambda key:quotes[key],
        now_epoch=now,today=datetime(2026,12,10,tzinfo=IST),
    )
    assert reason is None
    assert selection.instrument_key == "ATM"
    assert selection.selection == "ATM"


def test_option_selector_falls_back_to_itm_when_atm_spread_fails():
    expiry = datetime(2026,12,31,tzinfo=IST)
    contracts = [Contract("ATM",100,"PE",expiry),Contract("ITM",105,"PE",expiry)]
    now = 1_800_000_000.0
    quotes = {
        "ATM":{"bid":9.0,"ask":10.0,"exchange_ts_ms":int(now*1000)},
        "ITM":{"bid":12.0,"ask":12.05,"exchange_ts_ms":int(now*1000)},
    }
    selection, reason = OptionSelector().select(
        contracts,"PUT",100,True,lambda key:quotes[key],
        now_epoch=now,today=datetime(2026,12,10,tzinfo=IST),
    )
    assert reason is None
    assert selection.instrument_key == "ITM"
    assert selection.selection == "ONE_STRIKE_ITM"


@pytest.mark.parametrize(
    "side,price,vwap,current_open,rvol,slope",
    [
        ("CALL", 102.0, 100.0, 100.8, 1.5, 0.1),
        ("PUT", 98.0, 100.0, 99.0, 1.3, -0.1),
    ],
)
def test_common_filter_thrust_and_rvol_exact_boundaries(
    side, price, vwap, current_open, rvol, slope
):
    ctx = _ctx(
        side, price=price, current_open=current_open,
        snapshot=IndicatorSnapshot(
            datetime(2026, 12, 10, 9, 30, tzinfo=IST),
            price, vwap, 2.0, rvol, 110.0, 90.0, 100.0, slope,
            True, True, True,
        ),
    )
    assert common_filter(ctx, side, "orb").rejection is None


@pytest.mark.parametrize(
    "side,price,vwap,current_open,rvol,slope",
    [
        ("CALL", 102.0, 100.0, 100.81, 1.5, 0.1),
        ("PUT", 98.0, 100.0, 98.99, 1.3, -0.1),
    ],
)
def test_common_filter_rejects_thrust_just_inside_wrong_side(
    side, price, vwap, current_open, rvol, slope
):
    ctx = _ctx(
        side, price=price, current_open=current_open,
        snapshot=IndicatorSnapshot(
            datetime(2026, 12, 10, 9, 30, tzinfo=IST),
            price, vwap, 2.0, rvol, 110.0, 90.0, 100.0, slope,
            True, True, True,
        ),
    )
    assert common_filter(ctx, side, "orb").rejection == "thrust_from_open_below_minimum"


@pytest.mark.parametrize(
    "side,price,vwap,current_open,rvol,slope",
    [
        ("CALL", 105.0, 100.0, 103.8, 1.5, 0.1),
        ("PUT", 94.0, 100.0, 95.0, 1.3, -0.1),
    ],
)
def test_common_filter_vwap_distance_exact_limits_pass(
    side, price, vwap, current_open, rvol, slope
):
    ctx = _ctx(
        side, price=price, current_open=current_open,
        snapshot=IndicatorSnapshot(
            datetime(2026, 12, 10, 9, 30, tzinfo=IST),
            price, vwap, 2.0, rvol, 110.0, 90.0, 100.0, slope,
            True, True, True,
        ),
    )
    assert common_filter(ctx, side, "orb").rejection is None


@pytest.mark.parametrize(
    "side,price,vwap,rvol",
    [
        ("CALL", 100.0, 100.0, 1.5),
        ("PUT", 100.0, 100.0, 1.3),
    ],
)
def test_common_filter_requires_strict_price_side_of_vwap(side, price, vwap, rvol):
    ctx = _ctx(
        side, price=price,
        snapshot=IndicatorSnapshot(
            datetime(2026, 12, 10, 9, 30, tzinfo=IST),
            price, vwap, 2.0, rvol, 110.0, 90.0, 100.0, 0.1,
            True, True, True,
        ),
    )
    assert common_filter(ctx, side, "vwap_pullback").rejection == (
        "price_not_above_vwap" if side == "CALL" else "price_not_below_vwap"
    )


def test_common_filter_does_not_apply_slope_until_three_candles_closed():
    ctx = _ctx("CALL", closed_today=_ctx("CALL").closed_today[:2])
    ctx.snapshot = IndicatorSnapshot(
        ctx.now, ctx.price, ctx.snapshot.vwap, ctx.snapshot.atr, 1.5,
        110.0, 90.0, 100.0, None, True, True, True,
    )
    assert common_filter(ctx, "CALL", "orb").rejection is None


@pytest.mark.parametrize(
    "side,rs,rvol,nifty_price,nifty_vwap",
    [
        ("CALL", 0.3, 1.8, 101.0, 100.0),
        ("PUT", -0.3, 1.5, 99.0, 100.0),
    ],
)
def test_stock_common_filter_relative_strength_and_nifty_boundaries(
    side, rs, rvol, nifty_price, nifty_vwap
):
    price = 102.0 if side == "CALL" else 98.0
    vwap = 100.0
    ctx = _ctx(
        side, is_index=False, price=price, current_open=(100.8 if side == "CALL" else 99.0),
        relative_strength_pct=rs, nifty_future_price=nifty_price, nifty_vwap=nifty_vwap,
        snapshot=IndicatorSnapshot(
            datetime(2026, 12, 10, 9, 30, tzinfo=IST),
            price, vwap, 2.0, rvol, 110.0, 90.0, 100.0, 0.1 if side == "CALL" else -0.1,
            True, True, True,
        ),
    )
    assert common_filter(ctx, side, "orb").rejection is None


@pytest.mark.parametrize(
    "side,price,vwap,current_open,rvol,slope",
    [
        ("CALL", 102.2, 100.0, 101.0, 1.5, 0.1),
        ("CALL", 103.0, 100.0, 101.8, 1.5, 0.1),
        ("PUT", 99.3, 101.0, 100.3, 1.3, -0.1),
        ("PUT", 98.1, 101.0, 99.1, 1.3, -0.1),
    ],
)
def test_orb_minimum_and_maximum_breakout_extension_boundaries(
    side, price, vwap, current_open, rvol, slope
):
    ctx = _ctx(
        side, price=price, current_open=current_open,
        snapshot=IndicatorSnapshot(
            datetime(2026, 12, 10, 9, 30, tzinfo=IST),
            price, vwap, 2.0, rvol, 110.0, 90.0, 100.0, slope,
            True, True, True,
        ),
    )
    assert evaluate_orb(ctx, side).setup is not None




@pytest.mark.parametrize(
    "side,price,level,current_open,vwap,rvol,slope,day_open,last_close",
    [
        ("CALL", 105.2, 105.0, 104.0, 103.0, 1.5, 0.1, 104.0, 105.0),
        ("CALL", 106.0, 105.0, 104.8, 103.0, 1.5, 0.1, 104.0, 105.0),
        ("PUT", 89.8, 90.0, 90.8, 92.0, 1.3, -0.1, 96.0, 90.0),
        ("PUT", 88.6, 90.0, 89.6, 92.0, 1.3, -0.1, 96.0, 90.0),
    ],
)
def test_pdh_pdl_breakout_extension_boundaries(
    side, price, level, current_open, vwap, rvol, slope, day_open, last_close
):
    last_bar = _bar(0, last_close, last_close + 0.1, last_close - 0.1, last_close)
    ctx = _ctx(
        side, now=datetime(2026, 12, 10, 10, 0, tzinfo=IST),
        price=price, current_open=current_open, day_open=day_open,
        closed_today=[last_bar],
        snapshot=IndicatorSnapshot(
            datetime(2026, 12, 10, 10, 0, tzinfo=IST),
            price, vwap, 2.0, rvol, 110.0, 90.0, 100.0, slope,
            True, True, True,
        ),
        previous_levels=DailyLevels(
            datetime(2026, 12, 9).date(),
            level if side == "CALL" else 110.0,
            level if side == "PUT" else 90.0,
            100.0,
        ),
    )
    assert evaluate_pdh_pdl(ctx, side).setup is not None


@pytest.mark.parametrize(
    "side,day_open,first_open,first_high,first_low,first_close,price,current_open,vwap,rvol,day_low,day_high",
    [
        ("CALL", 100.3, 100.3, 101.0, 100.2, 100.8, 101.2, 100.0, 100.5, 1.5, 100.1, 102.0),
        ("CALL", 101.5, 101.5, 102.1, 101.4, 102.0, 102.3, 101.1, 101.5, 1.5, 101.2, 103.0),
        ("PUT", 99.7, 99.7, 99.8, 99.0, 99.2, 98.8, 99.8, 99.5, 1.3, 98.0, 99.9),
        ("PUT", 98.5, 98.5, 98.6, 97.9, 98.0, 97.7, 98.7, 98.5, 1.3, 97.0, 99.0),
    ],
)
def test_gap_go_index_gap_percentage_boundaries(
    side, day_open, first_open, first_high, first_low, first_close,
    price, current_open, vwap, rvol, day_low, day_high,
):
    first = Candle(
        "K", datetime(2026, 12, 10, 9, 15, tzinfo=IST),
        first_open, first_high, first_low, first_close, 1000, True,
    )
    ctx = _ctx(
        side, now=datetime(2026, 12, 10, 9, 25, tzinfo=IST),
        price=price, current_open=current_open, day_open=day_open,
        day_low=day_low, day_high=day_high, first_candle=first,
        snapshot=IndicatorSnapshot(
            datetime(2026, 12, 10, 9, 25, tzinfo=IST),
            price, vwap, 2.0, rvol, 110.0, 90.0, 100.0,
            0.1 if side == "CALL" else -0.1, True, True, True,
        ),
    )
    assert evaluate_gap_go(ctx, side).setup is not None


def test_vwap_pullback_call_put_exact_touch_close_and_trend_boundaries():
    call_bar = Candle(
        "K", datetime(2026, 12, 10, 10, 0, tzinfo=IST),
        100.0, 101.0, 100.6, 99.6, 1000, True,
    )
    call = _ctx(
        "CALL", now=datetime(2026, 12, 10, 10, 5, tzinfo=IST),
        price=101.2, day_high=103.0,
        snapshot=IndicatorSnapshot(
            datetime(2026, 12, 10, 10, 5, tzinfo=IST),
            101.2, 100.0, 2.0, 1.5, 110.0, 90.0, 100.0,
            0.1, True, True, True,
        ),
        closed_today=[call_bar],
    )
    put_bar = Candle(
        "K", datetime(2026, 12, 10, 10, 0, tzinfo=IST),
        100.0, 99.4, 99.0, 100.4, 1000, True,
    )
    put = _ctx(
        "PUT", now=datetime(2026, 12, 10, 10, 5, tzinfo=IST),
        price=98.8, day_low=97.0,
        snapshot=IndicatorSnapshot(
            datetime(2026, 12, 10, 10, 5, tzinfo=IST),
            98.8, 100.0, 2.0, 1.3, 110.0, 90.0, 100.0,
            -0.1, True, True, True,
        ),
        closed_today=[put_bar],
    )
    assert evaluate_vwap_pullback(call, "CALL").setup is not None
    assert evaluate_vwap_pullback(put, "PUT").setup is not None



@pytest.mark.parametrize(
    "side,rvol,is_index,expected_floor",
    [
        ("CALL", 1.4999, True, 1.5),
        ("PUT", 1.2999, True, 1.3),
        ("CALL", 1.7999, False, 1.8),
        ("PUT", 1.4999, False, 1.5),
    ],
)
def test_common_filter_rejects_rvol_just_below_each_side_and_universe_floor(
    side, rvol, is_index, expected_floor
):
    price = 102.0 if side == "CALL" else 98.0
    ctx = _ctx(
        side, is_index=is_index, price=price,
        relative_strength_pct=(0.3 if side == "CALL" else -0.3),
        nifty_future_price=(101.0 if side == "CALL" else 99.0),
        nifty_vwap=100.0,
        snapshot=IndicatorSnapshot(
            datetime(2026, 12, 10, 9, 30, tzinfo=IST),
            price, 100.0, 2.0, rvol, 110.0, 90.0, 100.0,
            0.1 if side == "CALL" else -0.1, True, True, True,
        ),
    )
    assert rvol < expected_floor
    assert common_filter(ctx, side, "vwap_pullback").rejection == "rvol_below_minimum"


@pytest.mark.parametrize(
    "side,expected",
    [
        ("CALL", "vwap_not_rising"),
        ("PUT", "vwap_not_falling"),
    ],
)
def test_common_filter_rejects_flat_vwap_slope_after_three_closed_candles(side, expected):
    ctx = _ctx(side)
    ctx.snapshot = IndicatorSnapshot(
        ctx.now, ctx.price, ctx.snapshot.vwap, ctx.snapshot.atr,
        ctx.snapshot.rvol, 110.0, 90.0, 100.0, 0.0,
        True, True, True,
    )
    assert common_filter(ctx, side, "orb").rejection == expected



def test_option_strike_reference_uses_index_spot_and_never_future_fallback():
    assert option_strike_reference(True, 25000.0, spot_price=24980.0) == 24980.0
    assert option_strike_reference(True, 25000.0, spot_price=None) is None
    assert option_strike_reference(False, 1500.0, spot_price=1490.0) == 1500.0
    assert option_strike_reference(True, 25000.0, spot_price=float("nan")) is None



def test_option_selector_rejects_non_finite_quote_values_and_clock():
    expiry = datetime(2026, 12, 31, tzinfo=IST)
    contracts = [Contract("ATM", 100, "CE", expiry)]
    now = 1_800_000_000.0
    selection, reason = OptionSelector().select(
        contracts, "CALL", 100, True,
        lambda key: {
            "bid": float("inf"), "ask": float("inf"),
            "exchange_ts_ms": int(now * 1000),
        },
        now_epoch=now, today=datetime(2026, 12, 10, tzinfo=IST),
    )
    assert selection is None
    assert reason == "option_depth_invalid"

    selection, reason = OptionSelector().select(
        contracts, "CALL", 100, True, lambda key: {},
        now_epoch=float("nan"), today=datetime(2026, 12, 10, tzinfo=IST),
    )
    assert selection is None
    assert reason == "invalid_quote_reference_time"



def test_option_selector_steps_one_full_strike_beyond_nearest_atm():
    expiry = datetime(2026, 12, 31, tzinfo=IST)
    selector = OptionSelector()
    calls = [
        Contract("C95", 95, "CE", expiry),
        Contract("C100", 100, "CE", expiry),
        Contract("C105", 105, "CE", expiry),
    ]
    puts = [
        Contract("P95", 95, "PE", expiry),
        Contract("P100", 100, "PE", expiry),
        Contract("P105", 105, "PE", expiry),
    ]
    call_candidates = selector._ordered_candidates(
        calls, "CALL", 102.0, datetime(2026, 12, 10, tzinfo=IST)
    )
    put_candidates = selector._ordered_candidates(
        puts, "PUT", 98.0, datetime(2026, 12, 10, tzinfo=IST)
    )
    assert [(row.key, label) for row, label in call_candidates] == [
        ("C100", "ATM"), ("C95", "ONE_STRIKE_ITM")
    ]
    assert [(row.key, label) for row, label in put_candidates] == [
        ("P100", "ATM"), ("P105", "ONE_STRIKE_ITM")
    ]



def test_index_spot_quote_requires_fresh_timestamped_market_price():
    now = 1_800_000_000.0
    price, reason = fresh_index_spot_price(
        {"ltp": 25000.0, "exchange_ts_ms": int(now * 1000)}, now
    )
    assert price == 25000.0
    assert reason is None

    price, reason = fresh_index_spot_price(
        {"ltp": 25000.0, "exchange_ts_ms": int((now - 6) * 1000)}, now
    )
    assert price is None
    assert reason == "index_spot_quote_stale"

    price, reason = fresh_index_spot_price({"ltp": 25000.0}, now)
    assert price is None
    assert reason == "index_spot_timestamp_missing"

    price, reason = fresh_index_spot_price(
        {"ltp": float("inf"), "exchange_ts_ms": int(now * 1000)}, now
    )
    assert price is None
    assert reason == "index_spot_price_invalid"
