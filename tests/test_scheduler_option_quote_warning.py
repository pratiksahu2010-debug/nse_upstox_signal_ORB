from datetime import datetime, timedelta

from app import scheduler
from app.config import IST


def test_disabled_rest_full_quote_fallback_does_not_warn_when_snapquote_is_primary():
    class Client:
        def diagnostics(self):
            return {"optional_data_disabled": ["full_quotes"]}

    class Engine:
        client = Client()

        def __init__(self):
            self.last_heartbeat = {}
            self.messages = []

        def notify(self, message):
            self.messages.append(message)

    engine = Engine()
    now = datetime(2026, 11, 23, 10, 0, tzinfo=IST)
    scheduler._notify_option_quote_access(engine, now)
    scheduler._notify_option_quote_access(engine, now + timedelta(minutes=4))
    scheduler._notify_option_quote_access(engine, now + timedelta(minutes=5))
    assert engine.messages == []


def test_option_quote_warning_remains_silent_when_liquidity_gate_is_disabled():
    class Client:
        def diagnostics(self):
            return {"optional_data_disabled": ["full_quotes"]}

    class Engine:
        client = Client()
        last_heartbeat = {}

        def __init__(self):
            self.messages = []

        def notify(self, message):
            self.messages.append(message)

    engine = Engine()
    scheduler._notify_option_quote_access(engine, datetime(2026, 11, 23, 10, 0, tzinfo=IST))
    assert engine.messages == []
