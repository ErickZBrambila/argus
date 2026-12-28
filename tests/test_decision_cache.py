"""Decision reuse must be per account and per holding state.

Regression: the cache was keyed by symbol only, so the default account reused
the agentic account's INTC decision ("You bought at $118.64 … SELL") for a
stock it didn't hold, and the sell silently did nothing, 2,127 times.
"""
from __future__ import annotations

from types import SimpleNamespace

from argus.engine.autopilot import Autopilot


def _sig(**kw):
    base = {"symbol": "INTC", "composite": "bearish", "rsi": 40.0, "macd_hist": -0.5, "confidence": 0.6}
    base.update(kw)
    return SimpleNamespace(**base)


def _pilot():
    return SimpleNamespace(_last_evaluated_signals={}, _last_decisions={})


def test_stable_signal_reuses_same_accounts_decision():
    p = _pilot()
    key = ("agentic", "INTC", True)
    p._last_evaluated_signals[key] = _sig()
    assert Autopilot._should_decide(p, _sig(rsi=41.0), key) is False


def test_other_account_does_not_reuse_decision():
    p = _pilot()
    p._last_evaluated_signals[("agentic", "INTC", True)] = _sig()
    assert Autopilot._should_decide(p, _sig(), ("default", "INTC", False)) is True


def test_change_in_holding_forces_fresh_decision():
    p = _pilot()
    p._last_evaluated_signals[("agentic", "INTC", True)] = _sig()
    # Position was sold: the cached "holding" decision must not be reused.
    assert Autopilot._should_decide(p, _sig(), ("agentic", "INTC", False)) is True


def test_signal_shift_still_triggers_decision():
    p = _pilot()
    key = ("default", "INTC", False)
    p._last_evaluated_signals[key] = _sig()
    assert Autopilot._should_decide(p, _sig(composite="bullish"), key) is True
