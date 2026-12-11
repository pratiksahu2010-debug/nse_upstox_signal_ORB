import threading
from datetime import datetime

from app.config import IST
from app.four_engine.notifier import AsyncNotifier
from app.four_engine.risk import RiskBook
from app.four_engine.storage import MemoryFourEngineStateStore


def test_async_notifier_sends_once_and_persists_dedupe():
    store = MemoryFourEngineStateStore()
    book = RiskBook(store)
    delivered = []
    done = threading.Event()

    def sender(message):
        delivered.append(message)
        done.set()
        return True

    notifier = AsyncNotifier(sender, book)
    notifier.start()
    assert notifier.enqueue("signal-1", "CALL alert") is True
    assert done.wait(2.0)
    notifier.stop()
    assert delivered == ["CALL alert"]
    assert book.claim_notification("signal-1", "CALL alert") is False
    assert book.state["notifications"]["signal-1"]["status"] == "sent"


def test_queued_notification_is_recovered_after_restart():
    store = MemoryFourEngineStateStore()
    first = RiskBook(store)
    assert first.claim_notification("exit-1", "Exit update") is True

    restored = RiskBook(store)
    delivered = []
    done = threading.Event()

    def sender(message):
        delivered.append(message)
        done.set()
        return True

    notifier = AsyncNotifier(sender, restored)
    notifier.start()
    assert done.wait(2.0)
    notifier.stop()
    assert delivered == ["Exit update"]
    assert restored.state["notifications"]["exit-1"]["status"] == "sent"


def test_failed_or_dispatching_notification_is_never_requeued():
    store = MemoryFourEngineStateStore()
    book = RiskBook(store)
    assert book.claim_notification("ambiguous-1", "May already have reached Telegram") is True
    book.mark_notification("ambiguous-1", "dispatching")
    book.mark_notification("ambiguous-1", "failed")

    restored = RiskBook(store)
    assert restored.pending_notifications() == []
    assert restored.claim_notification("ambiguous-1", "same alert") is False
