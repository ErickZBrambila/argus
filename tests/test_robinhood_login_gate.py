"""Tests for the Robinhood login retry gate (argus.broker.robinhood).

Guards against the Dec 2026 login loop: overlapping, unbounded login attempts
got Robinhood's device-approval check rate-limited (HTTP 429), and a failed
login at startup crashed Argus.
"""
from __future__ import annotations

import threading

import pytest

import argus.broker.robinhood as rb


class _Clock:
    def __init__(self) -> None:
        self.now = 1_000.0

    def __call__(self) -> float:
        return self.now

    def advance_min(self, minutes: float) -> None:
        self.now += minutes * 60


@pytest.fixture
def clock(monkeypatch):
    c = _Clock()
    monkeypatch.setattr(rb.time, "monotonic", c)
    return c


@pytest.fixture(autouse=True)
def reset_gate(monkeypatch):
    monkeypatch.setattr(rb, "_rh_session_active", False)
    monkeypatch.setattr(rb, "_keepalive_started", True)  # never spawn the thread
    monkeypatch.setattr(rb, "_reauth_fail_count", 0)
    monkeypatch.setattr(rb, "_reauth_next_allowed", 0.0)
    monkeypatch.setattr(rb, "_reauth_halted", False)
    monkeypatch.setattr(rb, "_reauth_lock", threading.Lock())
    # Keychain lookup in reauth() must not touch the real keychain.
    import argus.secrets
    monkeypatch.setattr(argus.secrets, "get_secret", lambda name: None)


@pytest.fixture
def login_calls(monkeypatch):
    """Patch RobinhoodBroker._login; set calls.fail to control the outcome."""
    class Calls:
        count = 0
        fail = True

    def fake_login(self):
        Calls.count += 1
        if Calls.fail:
            raise RuntimeError("device approval pending")
        rb._rh_session_active = True

    monkeypatch.setattr(rb.RobinhoodBroker, "_login", fake_login)
    return Calls


def _live_broker(account: str = "") -> rb.RobinhoodBroker:
    return rb.RobinhoodBroker("u", "p", paper=False, account_number=account)


def test_startup_login_failure_does_not_raise(clock, login_calls):
    broker = _live_broker()
    assert login_calls.count == 1
    assert broker._logged_in is False
    assert rb.auth_status()["fail_count"] == 1


def test_extra_brokers_at_startup_do_not_retry_during_backoff(clock, login_calls):
    _live_broker()
    _live_broker("111")
    _live_broker("222")
    assert login_calls.count == 1


def test_backoff_then_halt_after_max_attempts(clock, login_calls):
    broker = _live_broker()                       # attempt 1 → 5m backoff
    assert broker.reauth() is False
    assert login_calls.count == 1                 # blocked by backoff

    for wait_min, expected_calls in ((5, 2), (10, 3), (20, 4)):
        clock.advance_min(wait_min)
        assert broker.reauth() is False
        assert login_calls.count == expected_calls

    assert rb.auth_status()["halted"] is True
    clock.advance_min(24 * 60)
    assert broker.reauth() is False
    assert login_calls.count == 4                 # halted: no more attempts


def test_success_resets_gate_and_is_shared_across_instances(clock, login_calls):
    first = _live_broker()
    other = _live_broker("111")
    clock.advance_min(5)
    login_calls.fail = False
    assert first.reauth() is True
    assert rb.auth_status() == {
        "session_active": True, "fail_count": 0, "halted": False, "retry_in_s": 0,
    }
    assert other._logged_in is True               # process-wide session


def test_concurrent_reauth_runs_only_one_login(clock, monkeypatch):
    started, release = threading.Event(), threading.Event()
    calls = []

    def slow_login(self):
        calls.append(1)
        started.set()
        release.wait(5)
        raise RuntimeError("timed out waiting for approval")

    monkeypatch.setattr(rb.RobinhoodBroker, "_login", slow_login)
    rb._rh_session_active = True                  # pretend startup succeeded
    broker = _live_broker()

    t = threading.Thread(target=broker.reauth)
    t.start()
    assert started.wait(5)
    assert broker.reauth() is False               # second caller (e.g. keep-alive)
    release.set()
    t.join(5)
    assert len(calls) == 1
