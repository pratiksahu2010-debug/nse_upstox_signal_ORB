from datetime import datetime

import pandas as pd

from app.config import IST
from app.common import SymbolInfo
from app.four_engine.candles import CandleBuilder
from app.four_engine.context import ContextFactory
from app.four_engine.models import Candle
from app.four_engine.warmup import warmup_from_frame


def _history_frame():
    sessions = pd.bdate_range(end="2026-12-09", periods=11)
    rows = []
    stamps = []
    for day_index, day in enumerate(sessions):
        for minute, price in ((15,100.0),(20,100.2),(25,100.1),(30,100.3)):
            stamps.append(pd.Timestamp(day.date()).tz_localize(IST)+pd.Timedelta(hours=9,minutes=minute))
            rows.append({
                "open":price,"high":price+0.4,"low":price-0.4,
                "close":price+0.1,"volume":1000+day_index*10,
            })
    return pd.DataFrame(rows,index=pd.DatetimeIndex(stamps)).sort_index()


def test_warmup_from_existing_frame_requires_eleven_sessions_and_ten_slot_days():
    frame = _history_frame()
    now = datetime(2026,12,10,8,30,tzinfo=IST)
    ready = warmup_from_frame("K",frame,now)
    assert ready.ready is True
    assert ready.sessions_found == 11
    assert ready.levels.previous_close == frame.loc[
        frame.index.date == datetime(2026,12,9).date()
    ].iloc[-1]["close"]

    short = warmup_from_frame("K",frame[frame.index.date != frame.index.date[-1]],now)
    assert short.ready is False
    assert short.reason == "insufficient_historical_sessions"


def test_seed_closed_sets_cumulative_volume_baseline_for_first_live_tick():
    builder = CandleBuilder("K")
    idx = pd.DatetimeIndex([
        pd.Timestamp("2026-12-10 09:15",tz=IST),
        pd.Timestamp("2026-12-10 09:20",tz=IST),
    ])
    frame = pd.DataFrame([
        {"open":100,"high":101,"low":99,"close":100.5,"volume":100},
        {"open":100.5,"high":102,"low":100,"close":101.5,"volume":20},
    ],index=idx)
    assert builder.seed_closed(frame,through=datetime(2026,12,10,9,25,tzinfo=IST)) == 2
    assert builder.last_cumulative_volume == 120
    tick = type("T",(),{
        "instrument_key":"K",
        "exchange_time":datetime(2026,12,10,9,25,tzinfo=IST),
        "exchange_ts_ms":int(datetime(2026,12,10,9,25,tzinfo=IST).timestamp()*1000),
        "ltp":102.0,"cumulative_volume":150,
    })()
    builder.on_tick(tick)
    assert builder.current.volume == 30


def test_context_factory_builds_stock_relative_strength_from_nifty_future():
    now = datetime(2026,12,10,9,35,tzinfo=IST)
    frame = _history_frame()
    nifty_warm = warmup_from_frame("K_NIFTY",frame,now)
    stock_warm = warmup_from_frame("K_STOCK",frame.assign(
        open=frame.open*0.1, high=frame.high*0.1, low=frame.low*0.1,
        close=frame.close*0.1, volume=frame.volume*10,
    ),now)

    def builder(key, base, volume):
        obj = CandleBuilder(key)
        for i, minute in enumerate((15,20,25)):
            stamp = datetime(2026,12,10,9,minute,tzinfo=IST)
            candle = Candle(key,stamp,base+i,base+i+1,base+i-0.5,base+i+0.5,
                            volume,True)
            obj.closed[stamp]=candle
        obj.current=Candle(
            key,datetime(2026,12,10,9,30,tzinfo=IST),
            base+3,base+4,base+2.5,base+3.5,volume,False,None,1,
        )
        return obj

    universe = type("U",(),{"normal":[
        SymbolInfo("NIFTY","K_NIFTY","normal",is_index=True),
        SymbolInfo("RELIANCE","K_STOCK","normal",is_index=False),
    ]})()
    factory = ContextFactory(
        universe,
        {"K_NIFTY":nifty_warm,"K_STOCK":stock_warm},
        {"K_NIFTY":builder("K_NIFTY",1000,100),
         "K_STOCK":builder("K_STOCK",100,100)},
    )
    contexts = factory.build_all(now)
    assert "NIFTY" in contexts and "RELIANCE" in contexts
    assert contexts["RELIANCE"].nifty_future_price == contexts["NIFTY"].price
    assert contexts["RELIANCE"].nifty_vwap == contexts["NIFTY"].snapshot.vwap
    assert contexts["RELIANCE"].relative_strength_pct is not None
