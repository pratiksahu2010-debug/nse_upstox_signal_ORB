from datetime import datetime, timedelta

import pandas as pd

from app.common import SymbolInfo
from app.config import IST
from app.db import MemoryStore
from app.engine import Engine, SymbolState
from app.universe import Universe


def test_premarket_warmup_retries_incomplete_symbols_before_open(monkeypatch):
    now = datetime(2026, 12, 11, 8, 40, tzinfo=IST)
    engine = Engine(client=object(), store=MemoryStore())
    engine.uni = Universe(
        normal=[SymbolInfo("AAA", "ANGEL:NSE:100", "normal")],
        configured_symbols=["AAA"],
        ready=True,
    )
    state = SymbolState(engine.uni.normal[0])
    engine.states[("normal", "AAA")] = state
    engine._mod_states = lambda module: [state]
    monkeypatch.setattr("app.engine._on", lambda name: True)
    calls = []

    def fake_warm(st, at, module):
        calls.append(at)
        if len(calls) == 1:
            st.warm_retry_at = at + timedelta(minutes=5)
            st.err = "temporary API throttle"
            return
        st.warm_day = at.date()
        st.warm_retry_at = None
        st.hist = pd.DataFrame(
            {"open": [1.0], "high": [1.0], "low": [1.0], "close": [1.0], "volume": [1.0]}
        )

    engine._warm = fake_warm
    engine.prewarm(now, "nse")
    assert ("nse", now.date()) not in engine.prewarmed
    assert len(calls) == 1

    engine.prewarm(now + timedelta(minutes=4), "nse")
    assert len(calls) == 1

    engine.prewarm(now + timedelta(minutes=5), "nse")
    assert ("nse", now.date()) in engine.prewarmed
    assert len(calls) == 2


def test_prewarm_includes_both_modules_when_both_are_enabled(monkeypatch):
    now = datetime(2026, 12, 11, 8, 40, tzinfo=IST)
    engine = Engine(client=object(), store=MemoryStore())
    info = SymbolInfo("AAA", "ANGEL:NSE:100", "normal")
    engine.uni = Universe(normal=[info], configured_symbols=["AAA"], ready=True)
    states = {
        "normal": SymbolState(info),
        "morning": SymbolState(info),
    }
    engine._mod_states = lambda module: [states[module]]
    monkeypatch.setattr("app.engine._on", lambda name: True)
    warmed = []

    def fake_warm(st, at, module):
        warmed.append(module)
        st.warm_day = at.date()
        st.hist = pd.DataFrame(
            {"open": [1.0], "high": [1.0], "low": [1.0], "close": [1.0], "volume": [1.0]}
        )

    engine._warm = fake_warm
    engine.prewarm(now, "nse")

    assert set(warmed) == {"normal", "morning"}
    assert len(warmed) == 2
