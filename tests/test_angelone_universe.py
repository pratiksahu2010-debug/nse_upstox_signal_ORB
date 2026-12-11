from datetime import datetime, timedelta

from app.config import IST
from app.universe import resolve_angelone


def _row(token, symbol, name, expiry="", strike="-1", lotsize="1",
         instrumenttype="", exch_seg="nse_cm", tick_size="5.000000"):
    return {
        "token": str(token), "symbol": symbol, "name": name,
        "expiry": expiry, "strike": strike, "lotsize": lotsize,
        "instrumenttype": instrumenttype, "exch_seg": exch_seg,
        "tick_size": tick_size,
    }


def test_angelone_master_maps_cash_stock_and_index_futures_options():
    today = datetime(2026, 12, 11, 8, 40, tzinfo=IST)
    expiry = (today + timedelta(days=14)).strftime("%d%b%Y").upper()
    rows = [
        _row("100", "RELIANCE-EQ", "RELIANCE", tick_size="5.000000"),
        _row("101", "Nifty 50", "NIFTY", instrumenttype="AMXIDX"),
        _row("200", "RELIANCE27DECFUT", "RELIANCE", expiry, lotsize="250",
             instrumenttype="FUTSTK", exch_seg="nse_fo"),
        _row("201", "RELIANCE27DEC2500CE", "RELIANCE", expiry, strike="250000",
             lotsize="250", instrumenttype="OPTSTK", exch_seg="nse_fo"),
        _row("202", "RELIANCE27DEC2500PE", "RELIANCE", expiry, strike="250000",
             lotsize="250", instrumenttype="OPTSTK", exch_seg="nse_fo"),
        _row("300", "NIFTY27DECFUT", "NIFTY", expiry, lotsize="25",
             instrumenttype="FUTIDX", exch_seg="nse_fo"),
        _row("301", "NIFTY27DEC26000CE", "NIFTY", expiry, strike="2600000",
             lotsize="25", instrumenttype="OPTIDX", exch_seg="nse_fo"),
        _row("302", "NIFTY27DEC26000PE", "NIFTY", expiry, strike="2600000",
             lotsize="25", instrumenttype="OPTIDX", exch_seg="nse_fo"),
        _row("999", "OTHER-EQ", "OTHER"),
    ]

    universe = resolve_angelone(
        rows, today, ["RELIANCE"], index_allowlist=["NIFTY"], require_options=True
    )

    assert {item.symbol for item in universe.normal} == {"RELIANCE", "NIFTY"}
    stock = next(item for item in universe.normal if item.symbol == "RELIANCE")
    index = next(item for item in universe.normal if item.symbol == "NIFTY")
    assert stock.key == "ANGEL:NSE:100"
    assert stock.lot == 250
    assert stock.tick == 0.05
    assert index.key == "ANGEL:NFO:300"
    assert universe.spot_keys["NIFTY"] == "ANGEL:NSE:101"
    assert all(item.strike == 2500.0 for item in universe.options["RELIANCE"])
    assert all(item.strike == 26000.0 for item in universe.options["NIFTY"])
    assert "ANGEL:NSE:999" not in universe.instrument_meta


def test_angelone_master_requires_both_option_sides_for_same_expiry():
    today = datetime(2026, 12, 11, 8, 40, tzinfo=IST)
    expiry = (today + timedelta(days=14)).strftime("%d%b%Y").upper()
    rows = [
        _row("100", "RELIANCE-EQ", "RELIANCE"),
        _row("200", "RELIANCEFUT", "RELIANCE", expiry, lotsize="250",
             instrumenttype="FUTSTK", exch_seg="nse_fo"),
        _row("201", "RELIANCE2500CE", "RELIANCE", expiry, strike="250000",
             lotsize="250", instrumenttype="OPTSTK", exch_seg="nse_fo"),
    ]
    universe = resolve_angelone(rows, today, ["RELIANCE"], index_allowlist=[], require_options=True)
    assert universe.normal == []
    assert universe.dropped["normal"] == ["RELIANCE"]


def test_angelone_resolver_preserves_the_exact_configured_150_symbol_universe(monkeypatch):
    from app import symbols
    from app.universe import build_universe

    today = datetime(2026, 12, 11, 8, 40, tzinfo=IST)
    expiry = (today + timedelta(days=14)).strftime("%d%b%Y").upper()
    rows = []
    token = 1000
    for name in symbols.FIXED_STOCK_SYMBOLS:
        rows.append(_row(str(token), f"{name}-EQ", name))
        token += 1
        rows.append(_row(str(token), f"{name}25DECFUT", name, expiry,
                         lotsize="250", instrumenttype="FUTSTK", exch_seg="nse_fo"))
        token += 1
        for side in ("CE", "PE"):
            rows.append(_row(str(token), f"{name}25DEC1000{side}", name, expiry,
                             strike="100000", lotsize="250",
                             instrumenttype="OPTSTK", exch_seg="nse_fo"))
            token += 1
    for name in symbols.FIXED_INDEX_SYMBOLS:
        rows.append(_row(str(token), f"{name} INDEX", name, instrumenttype="AMXIDX"))
        token += 1
        rows.append(_row(str(token), f"{name}25DECFUT", name, expiry,
                         lotsize="25", instrumenttype="FUTIDX", exch_seg="nse_fo"))
        token += 1
        for side in ("CE", "PE"):
            rows.append(_row(str(token), f"{name}25DEC26000{side}", name, expiry,
                             strike="2600000", lotsize="25",
                             instrumenttype="OPTIDX", exch_seg="nse_fo"))
            token += 1

    monkeypatch.setattr("app.universe.angel_stream_master", lambda: iter(rows))
    universe = build_universe(today=today)

    assert universe.ready is True
    assert len(universe.normal) == 150
    assert {item.symbol for item in universe.normal} == set(symbols.FIXED_FNO_SYMBOLS)
    assert len(universe.configured_symbols) == 150
    assert universe.validation_errors == []
