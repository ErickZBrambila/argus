"""Tests for the borrowed Robinhood MCP token (argus.broker.robinhood_mcp).

Argus must never renew the token itself, must not hit Robinhood with a token it
knows is dead, must log one warning per outage (not one per call), and must
pick up a token Claude Code re-issues without a restart.
"""
from __future__ import annotations

import logging
import threading
from types import SimpleNamespace

import pytest

import argus.broker.robinhood_mcp as m
from argus.engine.autopilot import Autopilot

HOUR_MS = 3_600_000
NOW_MS = 1_800_000_000_000


class _Clock:
    def __init__(self) -> None:
        self.mono = 10_000.0

    def advance_min(self, minutes: float) -> None:
        self.mono += minutes * 60


@pytest.fixture
def env(monkeypatch):
    clock = _Clock()
    monkeypatch.setattr(m.time, "monotonic", lambda: clock.mono)
    monkeypatch.setattr(m.time, "time", lambda: NOW_MS / 1000)
    monkeypatch.setattr(m, "_token_cache", {})
    monkeypatch.setattr(m, "_token_lock", threading.Lock())
    monkeypatch.setattr(m, "_last_load", 0.0)
    monkeypatch.setattr(m, "_rejected_token", None)
    monkeypatch.setattr(m, "_warned_state", "ok")

    state = SimpleNamespace(keychain={}, loads=0, posts=[], status=200)

    def fake_load():
        state.loads += 1
        return dict(state.keychain)

    class Resp:
        def __init__(self, code):
            self.status_code = code
            self.text = 'data: {"result": {"structuredContent": {"ok": true}}}'

        def raise_for_status(self):
            if self.status_code >= 400:
                raise RuntimeError(self.status_code)

    def fake_post(url, json, headers, timeout):
        state.posts.append(headers["Authorization"])
        return Resp(state.status)

    monkeypatch.setattr(m, "_load_token_from_keychain", fake_load)
    monkeypatch.setattr(m.requests, "post", fake_post)
    state.clock = clock
    return state


def _token(name: str, hours_left: float) -> dict:
    return {"accessToken": name, "expiresAt": NOW_MS + int(hours_left * HOUR_MS)}


def test_valid_token_is_used(env):
    env.keychain = _token("good", 24)
    assert m._call_tool("x", {}) == {"ok": True}
    assert env.posts == ["Bearer good"]


def test_expired_token_fails_fast_without_http_or_renewal(env, caplog):
    env.keychain = _token("old", -1)
    with caplog.at_level(logging.WARNING, logger=m.__name__):
        for _ in range(50):
            with pytest.raises(RuntimeError):
                m._call_tool("x", {})
    assert env.posts == []                         # never sent a dead token, never refreshed
    assert env.loads == 1                          # keychain re-read is throttled
    assert len([r for r in caplog.records if "token expired" in r.message]) == 1


def test_new_token_from_claude_code_is_picked_up(env):
    env.keychain = _token("old", -1)
    with pytest.raises(RuntimeError):
        m._call_tool("x", {})
    env.keychain = _token("fresh", 120)            # user re-authenticated in Claude Code
    env.clock.advance_min(5)
    with pytest.raises(RuntimeError):              # not re-read yet (throttled)
        m._call_tool("x", {})
    env.clock.advance_min(6)
    assert m._call_tool("x", {}) == {"ok": True}
    assert env.posts == ["Bearer fresh"]


def test_401_rereads_keychain_once_then_stops_calling(env):
    env.keychain = _token("revoked", 24)
    env.status = 401
    with pytest.raises(RuntimeError):
        m._call_tool("x", {})
    assert env.posts == ["Bearer revoked"]         # same token in keychain → no retry
    with pytest.raises(RuntimeError):
        m._call_tool("x", {})
    assert env.posts == ["Bearer revoked"]         # known-bad token is not sent again
    assert m.token_status()["state"] == "rejected"


def test_401_retries_with_newer_keychain_token(env, monkeypatch):
    env.keychain = _token("stale", 24)
    m._get_access_token()
    env.keychain = _token("newer", 24)
    statuses = iter([401, 200])

    class Resp:
        def __init__(self):
            self.status_code = next(statuses)
            self.text = 'data: {"result": {"structuredContent": {"ok": true}}}'

        def raise_for_status(self):
            pass

    monkeypatch.setattr(
        m.requests, "post",
        lambda url, json, headers, timeout: (env.posts.append(headers["Authorization"]) or Resp()),
    )
    assert m._call_tool("x", {}) == {"ok": True}
    assert env.posts == ["Bearer stale", "Bearer newer"]


# ── Autopilot alerts ─────────────────────────────────────────────────────────

def _pilot():
    sent = []
    return SimpleNamespace(
        _notifier=SimpleNamespace(send=lambda subj, body: sent.append(subj)),
        _mcp_alerted=set(),
        _MCP_EXPIRY_WARN_HOURS=Autopilot._MCP_EXPIRY_WARN_HOURS,
    ), sent


def test_alerts_once_before_expiry_once_when_down_and_rearms(env):
    pilot, sent = _pilot()
    env.keychain = _token("t1", 100)
    Autopilot._check_mcp_token(pilot)
    assert sent == []

    env.keychain = _token("t1", 30)                # same session, nearer expiry
    m._token_cache.update(env.keychain)
    for _ in range(3):
        Autopilot._check_mcp_token(pilot)
    assert len(sent) == 1 and "expires in 30h" in sent[0]

    m._token_cache.update(_token("t1", -1))        # it expired
    for _ in range(3):
        Autopilot._check_mcp_token(pilot)
    assert len(sent) == 2 and "stopped working" in sent[1]

    env.keychain = _token("t2", 150)               # user reconnected
    env.clock.advance_min(11)
    Autopilot._check_mcp_token(pilot)
    m._token_cache.update(_token("t2", 20))
    Autopilot._check_mcp_token(pilot)
    assert len(sent) == 3 and "expires in 20h" in sent[2]
