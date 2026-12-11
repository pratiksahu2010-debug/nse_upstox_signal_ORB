import time
from datetime import date

import pytest

from app import angelone
from app.angelone import (
    AngelOneClient, AngelOneError, SlidingWindowBudget,
    instrument_key, parse_instrument_key, _totp, _epoch_ms,
)
from app.config import IST


def test_instrument_key_round_trip_and_master_segment_aliases():
    assert instrument_key("NFO", "123456") == "ANGEL:NFO:123456"
    assert instrument_key("nse_fo", "123456") == "ANGEL:NFO:123456"
    assert instrument_key("nse_cm", "123456") == "ANGEL:NSE:123456"
    assert parse_instrument_key("ANGEL:NSE_FO:123456") == ("NFO", "123456")
    assert parse_instrument_key("NSE_FO|123") == (None, None)


def test_totp_matches_rfc6238_sha1_vector():
    # RFC 6238 Appendix B, SHA-1, 8 digits, Unix time 59.
    assert _totp("GEZDGNBVGY3TQOJQGEZDGNBVGY3TQOJQ", at=59, digits=8) == "94287082"


def test_epoch_ms_parses_smartapi_iso_and_epoch_values():
    assert _epoch_ms(1795000000) == 1795000000000
    assert _epoch_ms("2026-11-18T10:00:00+05:30") is not None


def test_historical_budget_uses_conservative_published_caps():
    client = AngelOneClient()
    assert client.budget.caps == ((1.0, 2), (60.0, 40), (3600.0, 2000))
    assert client.quote_budget.caps == ((1.0, 1), (60.0, 500), (3600.0, 5000))


def test_budget_cooldown_is_fail_fast():
    budget = SlidingWindowBudget(2, 40, 2000)
    budget.defer(60)
    assert budget.is_deferred()
    with pytest.raises(Exception, match="rate-limit circuit"):
        budget.acquire()


def test_client_is_signal_only_and_does_not_expose_order_methods():
    client = AngelOneClient()
    assert not hasattr(client, "place_order")
    assert not hasattr(client, "modify_order")
    assert not hasattr(client, "cancel_order")
    assert client.credentials_configured is False


def test_historical_requires_valid_angel_instrument_key():
    client = AngelOneClient()
    with pytest.raises(AngelOneError, match="invalid Angel One instrument key"):
        client.historical("NSE_FO|123", None, None)


def test_historical_candle_calls_are_blocked_during_market_hours(monkeypatch):
    class MarketTime(__import__("datetime").datetime):
        @classmethod
        def now(cls, tz=None):
            return cls(2026, 12, 11, 10, 0, tzinfo=IST)

    monkeypatch.setattr(angelone, "datetime", MarketTime)
    client = AngelOneClient()
    assert client.historical_blocked(MarketTime(2026, 12, 11, 10, 0, tzinfo=IST))
    with pytest.raises(AngelOneError, match="historical_candle_market_hours_blocked"):
        client.historical("ANGEL:NSE:123", date(2026, 12, 1), date(2026, 12, 10))


def test_auth_failure_cooldown_prevents_parallel_login_storm(monkeypatch):
    client = AngelOneClient()
    client.credentials_configured = True
    client.auth_failed = True
    client.auth_retry_after = time.monotonic() + 60
    calls = []
    monkeypatch.setattr(client, "_login", lambda: calls.append("login"))
    with pytest.raises(AngelOneError, match="authentication retry cooldown"):
        client.ensure_session()
    assert calls == []


def test_instrument_master_uses_official_smartapi_user_doc_url():
    assert angelone.MASTER_URL == (
        "https://margincalculator.angelbroking.com/OpenAPI_File/files/OpenAPIScripMaster.json"
    )


def test_instrument_master_uses_official_smartapi_user_doc_url():
    assert angelone.MASTER_URL == (
        "https://margincalculator.angelbroking.com/OpenAPI_File/files/OpenAPIScripMaster.json"
    )
