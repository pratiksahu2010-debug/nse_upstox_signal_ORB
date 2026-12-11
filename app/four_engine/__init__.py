"""Isolated four-engine strategy package.

This package is intentionally not wired into the production scanner until its
data, replay, risk and notification phases have passed their tests.
"""
from .config import FOUR_ENGINE_CONFIG

__all__ = ["FOUR_ENGINE_CONFIG"]
