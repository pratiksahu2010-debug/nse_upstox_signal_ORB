"""Asynchronous Telegram dispatch; slow network I/O stays off the feed thread."""
import logging
import queue
import threading

log = logging.getLogger("four_engine.notifier")


class AsyncNotifier:
    def __init__(self, send_func, risk_book, max_retries=3):
        self.send_func = send_func
        self.risk_book = risk_book
        self.max_retries = max(1, int(max_retries))
        self._queue = queue.Queue()
        self._stop = threading.Event()
        self._thread = None
        self.sent = 0
        self.failed = 0

    def start(self):
        if self._thread is not None and self._thread.is_alive():
            return
        self._stop.clear()
        self._thread = threading.Thread(
            target=self._run, name="four-engine-telegram", daemon=True
        )
        self._thread.start()
        for event_id, message in self.risk_book.pending_notifications():
            self._queue.put((event_id, message))

    def enqueue(self, event_id, message):
        if not self.risk_book.claim_notification(event_id, message):
            return False
        self._queue.put((event_id, message))
        return True

    def _run(self):
        while not self._stop.is_set() or not self._queue.empty():
            try:
                event_id, message = self._queue.get(timeout=0.25)
            except queue.Empty:
                continue
            # Mark dispatching durably before the network call. On an
            # ambiguous timeout, do not retry: Telegram may have accepted the
            # message even if the acknowledgement was lost. This is at-most-once
            # delivery and avoids duplicate alerts across restarts.
            self.risk_book.mark_notification(event_id, "dispatching")
            delivered = False
            try:
                result = self.send_func(message)
                if result is False:
                    raise RuntimeError("Telegram sender returned false")
                delivered = True
            except Exception as exc:
                log.warning("four-engine Telegram delivery failed event=%s: %s",
                            event_id, type(exc).__name__)
            self.risk_book.mark_notification(event_id, "sent" if delivered else "failed")
            if delivered:
                self.sent += 1
            else:
                self.failed += 1
            self._queue.task_done()

    def stop(self, timeout=3.0):
        self._stop.set()
        if self._thread and self._thread.is_alive():
            self._thread.join(timeout=max(0.0, float(timeout)))

    def diagnostics(self):
        return {
            "running": bool(self._thread and self._thread.is_alive()),
            "queued": self._queue.qsize(),
            "sent": self.sent,
            "failed": self.failed,
        }
