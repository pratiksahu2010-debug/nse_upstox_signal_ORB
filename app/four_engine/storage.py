"""Durable state storage using the existing Neon/PostgreSQL store connection.

No new database service or local-disk dependency is introduced. The in-memory
adapter is for tests only; production should pass the existing PostgresStore.
"""
import json
import threading


class MemoryFourEngineStateStore:
    def __init__(self):
        self._state = {}
        self._lock = threading.Lock()

    def load_state(self):
        with self._lock:
            return json.loads(json.dumps(self._state, default=str))

    def save_state(self, state):
        with self._lock:
            self._state = json.loads(json.dumps(state, default=str))


class FourEngineStateStore:
    def __init__(self, existing_store, state_key="four_engine"):
        self.store = existing_store
        self.state_key = state_key
        self._memory = {} if getattr(existing_store, "kind", "") == "memory" else None
        self._lock = threading.Lock()

    def init(self):
        if self._memory is not None:
            return
        self.store._run("""
            CREATE TABLE IF NOT EXISTS four_engine_runtime_state (
                state_key TEXT PRIMARY KEY,
                state JSONB NOT NULL,
                updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
            )
        """)

    def load_state(self):
        if self._memory is not None:
            with self._lock:
                return json.loads(json.dumps(self._memory, default=str))
        row = self.store._run(
            "SELECT state FROM four_engine_runtime_state WHERE state_key=%s",
            (self.state_key,), "one",
        )
        if not row:
            return {}
        value = row[0]
        return json.loads(value) if isinstance(value, str) else dict(value or {})

    def save_state(self, state):
        if self._memory is not None:
            with self._lock:
                self._memory = json.loads(json.dumps(state, default=str))
            return
        payload = json.dumps(state, separators=(",", ":"), default=str)
        self.store._run("""
            INSERT INTO four_engine_runtime_state (state_key, state, updated_at)
            VALUES (%s, %s::jsonb, now())
            ON CONFLICT (state_key) DO UPDATE
               SET state=EXCLUDED.state, updated_at=now()
        """, (self.state_key, payload))
