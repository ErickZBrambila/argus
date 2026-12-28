"""Tests for host-sleep detection (argus.engine.sleep_detector + Autopilot alerts)."""
from __future__ import annotations

import time
from types import SimpleNamespace

from argus.engine.autopilot import Autopilot
from argus.engine.sleep_detector import SleepDetector


class _Clocks:
    """Wall clock keeps running during sleep; monotonic (mach_absolute_time) does not."""

    def __init__(self) -> None:
        self.wall = 1_800_000_000.0
        self.mono = 5_000.0

    def awake(self, minutes: float) -> None:
        self.wall += minutes * 60
        self.mono += minutes * 60

    def asleep(self, minutes: float) -> None:
        self.wall += minutes * 60


def _detector(c: _Clocks, **kw) -> SleepDetector:
    return SleepDetector(wall=lambda: c.wall, mono=lambda: c.mono, **kw)


def test_normal_loop_is_not_sleep():
    c = _Clocks()
    d = _detector(c)
    for _ in range(20):
        c.awake(5)                     # a normal 5-minute scan interval
        assert d.check() == 0.0
    assert d.should_alert() is False


def test_detects_sleep_duration():
    c = _Clocks()
    d = _detector(c)
    c.awake(1)
    c.asleep(47)
    assert round(d.check() / 60) == 47
    assert d.should_alert() is True


def test_short_gaps_below_threshold_ignored():
    c = _Clocks()
    d = _detector(c, threshold_s=120)
    c.asleep(1.5)
    assert d.check() == 0.0


def test_lid_closed_dark_wakes_produce_one_alert_with_total():
    c = _Clocks()
    d = _detector(c, alert_cooldown_s=3600)
    alerts = []
    for _ in range(6):                 # 20 min sleep, brief maintenance wake, repeat (~2h)
        c.asleep(20)
        d.check()
        if d.should_alert():
            alerts.append(d.mark_alerted())
        c.awake(0.2)
    # At most one alert per hour of wall time: one at the start, one an hour later.
    assert len(alerts) == 2
    assert alerts[0] == (20 * 60, 1)
    total_s, wakes = alerts[1]
    assert wakes == 3 and round(total_s / 60) == 60
    assert round(d.unreported_s / 60) == 40   # remainder waits for the next window


def test_real_clocks_do_not_report_sleep():
    d = SleepDetector()
    time.sleep(0.05)
    assert d.check() == 0.0


# ── Autopilot integration ────────────────────────────────────────────────────

def _pilot(c: _Clocks, session: str):
    sent = []
    pilot = SimpleNamespace(
        _sleep_detector=_detector(c),
        _market_session=session,
        _notifier=SimpleNamespace(send=lambda subj, body: sent.append((subj, body))),
        _SLEEP_ALERT_SESSIONS=Autopilot._SLEEP_ALERT_SESSIONS,
    )
    return pilot, sent


def test_alerts_during_market_hours():
    c = _Clocks()
    pilot, sent = _pilot(c, "open")
    c.asleep(47)
    Autopilot._check_host_sleep(pilot)
    assert len(sent) == 1 and sent[0][0] == "Mac was asleep 47 min — Argus missed scans"
    assert "StayAwake" in sent[0][1]


def test_overnight_sleep_logged_but_not_alerted_or_carried_over():
    c = _Clocks()
    pilot, sent = _pilot(c, "closed")
    c.asleep(8 * 60)
    Autopilot._check_host_sleep(pilot)
    assert sent == []
    pilot._market_session = "premarket"   # morning: overnight sleep must not be reported
    c.awake(3)
    Autopilot._check_host_sleep(pilot)
    assert sent == []
