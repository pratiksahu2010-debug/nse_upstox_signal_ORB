from datetime import datetime, timedelta
from types import SimpleNamespace

import pandas as pd

from app.config import IST
from app.four_engine.backtest import (
    ReplayContextBuilder, TickReplay, chronological_session_split, conservative_bar_exit,
)
from app.four_engine.models import (
    Candle, DailyLevels, IndicatorSnapshot, StrategyContext, StrategySetup, Tick,
)


def _tick(seconds, price):
    stamp = datetime(2026, 12, 10, 10, 0, tzinfo=IST) + timedelta(seconds=seconds)
    return Tick("NSE_FO|NIFTY", stamp, int(stamp.timestamp() * 1000), price, 1000 + seconds)


def _context(tick):
    now = tick.exchange_time
    snapshot = IndicatorSnapshot(
        timestamp=now, price=tick.ltp, vwap=99.0, atr=1.0, rvol=2.0,
        pdh=110.0, pdl=90.0, previous_close=100.0, vwap_slope=0.5,
        atr_ready=True, rvol_ready=True, source_complete=True,
    )
    return StrategyContext(
        symbol="NIFTY", instrument_key=tick.instrument_key, is_index=True,
        now=now, price=tick.ltp, current_open=99.0, current_high=tick.ltp,
        current_low=tick.ltp, current_volume=1000.0, elapsed_seconds=60.0,
        snapshot=snapshot, closed_today=[], history=[], day_open=99.0,
        day_high=tick.ltp, day_low=99.0, nifty_vwap=None,
        nifty_future_price=None, relative_strength_pct=None,
        previous_levels=DailyLevels(now.date(), 110.0, 90.0, 100.0),
    )


def test_tick_replay_uses_shared_setup_and_charges_costs(monkeypatch):
    replay = TickReplay(_context, round_trip_cost_bps=10, round_trip_slippage_bps=10)
    setup = StrategySetup(
        "orb", "NIFTY", "CALL", 100.0, 99.0, 100.0,
        datetime(2026, 12, 10, 10, 0, tzinfo=IST),
    )
    calls = {"n": 0}

    def evaluate(*args, **kwargs):
        calls["n"] += 1
        return setup if calls["n"] == 1 else None

    monkeypatch.setattr(replay.evaluator, "evaluate", evaluate)
    result = replay.run([_tick(0, 100.0), _tick(1, 98.0)])

    assert len(result.trades) == 1
    trade = result.trades[0]
    assert trade.exit_reason == "STOP_LOSS"
    assert trade.gross_points == -2.0
    assert trade.cost_points == 0.2
    assert trade.net_points == -2.2
    assert trade.r_multiple == -2.2
    assert result.metadata["price_basis"] == "underlying_only"
    assert result.metadata["option_premium_behaviour_included"] is False
    row = result.report()[0]
    assert row["engine"] == "orb"
    assert row["symbol"] == "NIFTY"
    assert row["side"] == "CALL"
    assert row["instrument_type"] == "INDEX"
    assert row["trades"] == 1
    assert row["win_rate_pct"] == 0.0
    engine_row = result.engine_report()[0]
    assert engine_row["engine"] == "orb"
    assert engine_row["side"] == "CALL"
    assert engine_row["symbols"] == 1


def test_tick_replay_partial_target_then_trail_exit_has_two_legs(monkeypatch):
    replay = TickReplay(_context)
    setup = StrategySetup(
        "orb", "NIFTY", "CALL", 100.0, 99.0, 100.0,
        datetime(2026, 12, 10, 10, 0, tzinfo=IST),
    )
    calls = {"n": 0}

    def evaluate(*args, **kwargs):
        calls["n"] += 1
        return setup if calls["n"] == 1 else None

    monkeypatch.setattr(replay.evaluator, "evaluate", evaluate)
    result = replay.run([_tick(0, 100.0), _tick(1, 102.0), _tick(2, 100.0)])

    trade = result.trades[0]
    assert len(trade.legs) == 2
    assert [leg["fraction"] for leg in trade.legs] == [0.5, 0.5]
    assert trade.exit_reason == "TRAIL_OR_BREAKEVEN_STOP"


def test_ambiguous_ohlc_bar_assumes_stop_first_for_both_directions():
    assert conservative_bar_exit("CALL", 98.0, 103.0, 97.0, 104.0) == "STOP_LOSS"
    assert conservative_bar_exit("PUT", 102.0, 97.0, 96.0, 103.0) == "STOP_LOSS"
    assert conservative_bar_exit("CALL", 98.0, 103.0, 99.0, 104.0) == "TARGET_ONE"
    assert conservative_bar_exit("PUT", 102.0, 97.0, 96.0, 101.0) == "TARGET_ONE"



def test_out_of_sample_split_keeps_whole_sessions_in_date_order():
    ticks = [
        Tick("K", datetime(2026, 12, day, 10, 0, tzinfo=IST),
             int(datetime(2026, 12, day, 10, 0, tzinfo=IST).timestamp() * 1000),
             100.0, 1000)
        for day in (7, 8, 9, 10)
    ]
    train, test, metadata = chronological_session_split(ticks, out_of_sample_sessions=1)
    assert {tick.exchange_time.date().day for tick in train} == {7, 8, 9}
    assert {tick.exchange_time.date().day for tick in test} == {10}
    assert metadata["out_of_sample_start"] == "2026-12-10"
    assert metadata["thresholds_optimized_by_splitter"] is False



def test_active_stop_is_monitored_even_when_entry_context_is_unavailable(monkeypatch):
    class IntermittentContext:
        def __call__(self, tick):
            return _context(tick) if tick.exchange_ts_ms == _tick(0, 100.0).exchange_ts_ms else None

        def symbol_for_tick(self, tick):
            return "NIFTY"

    replay = TickReplay(IntermittentContext())
    setup = StrategySetup(
        "orb", "NIFTY", "CALL", 100.0, 99.0, 100.0,
        datetime(2026, 12, 10, 10, 0, tzinfo=IST),
    )
    monkeypatch.setattr(replay.evaluator, "evaluate", lambda *args, **kwargs: setup)
    result = replay.run([_tick(0, 100.0), _tick(1, 98.0)])

    assert len(result.trades) == 1
    assert result.trades[0].exit_reason == "STOP_LOSS"
    assert result.trades[0].exit_price == 98.0



def test_out_of_sample_split_rejects_unsorted_ticks():
    middle = _tick(1, 101.0)
    middle = Tick(
        "OTHER", middle.exchange_time, middle.exchange_ts_ms,
        middle.ltp, middle.cumulative_volume,
    )
    ticks = [_tick(2, 100.0), middle, _tick(3, 102.0)]
    try:
        chronological_session_split(ticks, out_of_sample_sessions=1)
    except ValueError as exc:
        assert "globally chronological" in str(exc)
    else:
        raise AssertionError("unsorted tick tapes must not be silently reordered")


def test_replay_rejects_non_finite_prices():
    replay = TickReplay(_context)
    bad = _tick(0, float("nan"))
    result = replay.run([bad])
    assert result.trades == []
    assert result.skipped["invalid_price_or_timestamp"] == 1



def test_replay_result_exports_trade_and_grouped_csv(tmp_path, monkeypatch):
    replay = TickReplay(_context)
    setup = StrategySetup(
        "orb", "NIFTY", "CALL", 100.0, 99.0, 100.0,
        datetime(2026, 12, 10, 10, 0, tzinfo=IST),
    )
    calls = {"n": 0}

    def evaluate(*args, **kwargs):
        calls["n"] += 1
        return setup if calls["n"] == 1 else None

    monkeypatch.setattr(replay.evaluator, "evaluate", evaluate)
    result = replay.run([_tick(0, 100.0), _tick(1, 98.0)])
    trades_path = tmp_path / "trades.csv"
    report_path = tmp_path / "report.csv"
    engine_report_path = tmp_path / "engine-report.csv"
    result.write_trades_csv(trades_path)
    result.write_report_csv(report_path)
    result.write_engine_report_csv(engine_report_path)

    trades_csv = trades_path.read_text()
    report_csv = report_path.read_text()
    engine_report_csv = engine_report_path.read_text()
    assert "STOP_LOSS" in trades_csv
    assert "NIFTY" in report_csv
    assert "win_rate_pct" in report_csv
    assert "average_closed_r" in report_csv
    assert "engine" in engine_report_csv
    assert "symbols" in engine_report_csv



def test_static_warmup_fails_closed_on_all_ticks_of_later_session():
    info = SimpleNamespace(key="K", symbol="NIFTY", is_index=True)
    universe = SimpleNamespace(normal=[info])
    warmup = SimpleNamespace(ready=False, history=[], levels=None, reason="test_warmup_unavailable")
    builder = ReplayContextBuilder(universe, {"K": warmup})

    first_day = Tick(
        "K", datetime(2026, 12, 10, 9, 15, tzinfo=IST),
        int(datetime(2026, 12, 10, 9, 15, tzinfo=IST).timestamp() * 1000),
        100.0, 1000,
    )
    next_day = Tick(
        "K", datetime(2026, 12, 11, 9, 15, tzinfo=IST),
        int(datetime(2026, 12, 11, 9, 15, tzinfo=IST).timestamp() * 1000),
        101.0, 1000,
    )
    builder(first_day)
    builder(next_day)
    builder(Tick(
        "K", datetime(2026, 12, 11, 9, 15, 1, tzinfo=IST),
        int(datetime(2026, 12, 11, 9, 15, 1, tzinfo=IST).timestamp() * 1000),
        101.1, 1001,
    ))

    assert builder.diagnostics()["skipped"]["static_warmup_not_rolled_forward"] == 1



def test_date_aware_replay_warmup_uses_only_prior_session_history():
    sessions = pd.bdate_range("2026-11-23", periods=14)
    rows = []
    index = []
    for day_index, day in enumerate(sessions):
        for minute in (15, 20):
            index.append(pd.Timestamp(day.date()).tz_localize(IST) + pd.Timedelta(
                hours=9, minutes=minute
            ))
            price = 100.0 + day_index + minute / 100.0
            rows.append({
                "open": price, "high": price + 0.5,
                "low": price - 0.5, "close": price + 0.1,
                "volume": 1000 + day_index * 10,
            })
    frame = pd.DataFrame(rows, index=index)
    info = SimpleNamespace(key="K", symbol="NIFTY", is_index=True)
    universe = SimpleNamespace(normal=[info])
    builder = ReplayContextBuilder.from_frames(universe, {"K": frame})

    first_test_day = sessions[-2].date()
    next_test_day = sessions[-1].date()
    assert builder._prepare_session(first_test_day) is True
    assert builder.warmups["K"].ready is True
    first_history = builder.warmups["K"].history
    assert max(c.start.date() for c in first_history) < first_test_day

    assert builder._prepare_session(next_test_day) is True
    assert builder.warmups["K"].ready is True
    next_history = builder.warmups["K"].history
    assert max(c.start.date() for c in next_history) == first_test_day



def test_tick_replay_instance_cannot_be_reused():
    replay = TickReplay(_context)
    replay.run([])
    try:
        replay.run([])
    except RuntimeError as exc:
        assert "single-use" in str(exc)
    else:
        raise AssertionError("a replay instance must not carry state across datasets")



def test_replay_processes_completed_bar_exit_before_current_tick_exit(monkeypatch):
    class ClosingBarContext:
        def __call__(self, tick):
            context = _context(tick)
            if tick.exchange_ts_ms != _tick(0, 100.0).exchange_ts_ms:
                context.closed_today = [Candle(
                    instrument_key=tick.instrument_key,
                    start=datetime(2026, 12, 10, 9, 55, tzinfo=IST),
                    open=100.0, high=101.0, low=99.0, close=100.0,
                    complete=True,
                )]
            return context

    replay = TickReplay(ClosingBarContext())
    setup = StrategySetup(
        "orb", "NIFTY", "CALL", 100.0, 99.0, 100.0,
        datetime(2026, 12, 10, 10, 0, tzinfo=IST),
    )
    monkeypatch.setattr(replay.evaluator, "evaluate", lambda *args, **kwargs: setup)
    order = []

    def on_bar_close(*args, **kwargs):
        order.append("bar")
        return None

    def on_tick(*args, **kwargs):
        order.append("tick")
        return []

    monkeypatch.setattr(replay.exits, "on_bar_close", on_bar_close)
    monkeypatch.setattr(replay.exits, "on_tick", on_tick)
    replay.run([_tick(0, 100.0), _tick(1, 100.1)])
    assert order == ["bar", "tick"]



def test_end_of_data_positions_are_reported_as_marked_not_closed(monkeypatch):
    replay = TickReplay(_context)
    setup = StrategySetup(
        "orb", "NIFTY", "CALL", 100.0, 99.0, 100.0,
        datetime(2026, 12, 10, 10, 0, tzinfo=IST),
    )
    monkeypatch.setattr(replay.evaluator, "evaluate", lambda *args, **kwargs: setup)
    result = replay.run([_tick(0, 100.0)])

    trade = result.trades[0]
    assert trade.exit_reason == "END_OF_DATA_MARK"
    assert trade.marked_to_market is True
    assert result.report()[0]["marked_to_market_trades"] == 1
    assert result.report()[0]["closed_trades"] == 0
    assert result.report()[0]["win_rate_pct"] is None



def test_replay_skips_holiday_ticks_before_symbol_exit_processing():
    info = SimpleNamespace(key="K", symbol="NIFTY", is_index=True)
    universe = SimpleNamespace(normal=[info])
    warmup = SimpleNamespace(ready=False, history=[], levels=None, reason="holiday_test")
    context_builder = ReplayContextBuilder(
        universe, {"K": warmup}, trading_day_check=lambda day: False
    )
    replay = TickReplay(context_builder)
    tick = Tick(
        "K", datetime(2026, 12, 10, 10, 0, tzinfo=IST),
        int(datetime(2026, 12, 10, 10, 0, tzinfo=IST).timestamp() * 1000),
        100.0, 1000,
    )
    result = replay.run([tick])
    assert result.metadata["accepted_ticks"] == 0
    assert result.skipped["tick_outside_trading_session"] == 1



def test_replay_rejects_exchange_time_and_epoch_timestamp_mismatch():
    replay = TickReplay(_context)
    tick = _tick(0, 100.0)
    mismatched = Tick(
        tick.instrument_key, tick.exchange_time, tick.exchange_ts_ms + 5000,
        tick.ltp, tick.cumulative_volume,
    )
    result = replay.run([mismatched])
    assert result.trades == []
    assert result.skipped["timestamp_datetime_mismatch"] == 1



def test_out_of_sample_split_rejects_duplicate_tick_for_same_instrument():
    first = _tick(0, 100.0)
    duplicate = _tick(0, 101.0)
    try:
        chronological_session_split([first, duplicate], out_of_sample_sessions=1)
    except ValueError as exc:
        assert "duplicate or out-of-order" in str(exc)
    else:
        raise AssertionError("duplicate per-instrument ticks must be rejected")



def test_replay_skips_after_hours_ticks_before_symbol_exit_processing():
    info = SimpleNamespace(key="K", symbol="NIFTY", is_index=True)
    universe = SimpleNamespace(normal=[info])
    warmup = SimpleNamespace(ready=False, history=[], levels=None, reason="after_hours_test")
    context_builder = ReplayContextBuilder(universe, {"K": warmup})
    replay = TickReplay(context_builder)
    tick = Tick(
        "K", datetime(2026, 12, 10, 15, 31, tzinfo=IST),
        int(datetime(2026, 12, 10, 15, 31, tzinfo=IST).timestamp() * 1000),
        100.0, 1000,
    )
    result = replay.run([tick])
    assert result.metadata["accepted_ticks"] == 0
    assert result.skipped["tick_outside_trading_session"] == 1



def test_oos_split_counts_sessions_using_supplied_exchange_calendar():
    ticks = [
        Tick(
            "K", datetime(2026, 12, day, 10, 0, tzinfo=IST),
            int(datetime(2026, 12, day, 10, 0, tzinfo=IST).timestamp() * 1000),
            100.0, 1000,
        )
        for day in (7, 8, 9)
    ]
    train, test, metadata = chronological_session_split(
        ticks, out_of_sample_sessions=1,
        trading_day_check=lambda day: day.day != 8,
    )
    assert {tick.exchange_time.date().day for tick in train} == {7, 8}
    assert {tick.exchange_time.date().day for tick in test} == {9}
    assert metadata["in_sample_sessions"] == 1
    assert metadata["out_of_sample_sessions"] == 1
    assert metadata["calendar_validation"] == "exchange_calendar_supplied"
