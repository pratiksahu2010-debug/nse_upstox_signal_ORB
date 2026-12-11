from app.angelone import AngelOneClient


def test_full_quote_fallback_normalizes_smartapi_depth(monkeypatch):
    client = AngelOneClient()
    monkeypatch.setattr(client, "ensure_session", lambda: True)
    monkeypatch.setattr(client, "_post", lambda *args, **kwargs: {
        "data": {"fetched": [{
            "symbolToken": "123",
            "ltp": 101.25,
            "tradeVolume": 1000,
            "opnInterest": 5000,
            "exchFeedTime": "2026-12-11T10:00:00+05:30",
            "depth": {
                "buy": [{"price": 101.20, "quantity": 10, "orders": 2}],
                "sell": [{"price": 101.30, "quantity": 12, "orders": 3}],
            },
        }]}
    })
    quotes = client.full_quotes(["ANGEL:NFO:123"])
    quote = quotes["ANGEL:NFO:123"]

    assert quote["last_price"] == 101.25
    assert quote["ltp"] == 101.25
    assert quote["volume"] == 1000
    assert quote["oi"] == 5000
    assert quote["depth"]["buy"][0]["price"] == 101.20
    assert quote["depth"]["sell"][0]["price"] == 101.30
    assert quote["timestamp"] == quote["exchange_ts_ms"]

    from app.options import snapshot_metrics
    metrics = snapshot_metrics(quote)
    assert metrics["bid"] == 101.20
    assert metrics["ask"] == 101.30
    assert metrics["ltp"] == 101.25
    assert metrics["oi"] == 5000
