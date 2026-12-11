from pathlib import Path

from app.config import ENGINE


def test_scanner_worker_pool_is_bounded_for_small_render_instances():
    assert 8 <= ENGINE.workers <= 16


def test_candle_history_cap_covers_warm_sessions_and_current_day():
    # Eleven prior sessions plus the current session need roughly 900 five-minute candles.
    assert ENGINE.max_bars_kept == 1000


def test_runtime_does_not_install_unused_uvicorn_standard_extras():
    requirements = Path("requirements.txt").read_text(encoding="utf-8")
    assert "uvicorn[standard]" not in requirements
    assert "uvicorn>=" in requirements
