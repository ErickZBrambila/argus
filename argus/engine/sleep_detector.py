"""Detect when the host Mac was asleep, so missed scans never go unnoticed.

On macOS, time.monotonic() is backed by mach_absolute_time(), which stops
counting while the system sleeps, but the wall clock (time.time()) keeps going.
The difference between the two over one main-loop pass is how long the Mac
was asleep during it.

A closed lid sleeps the Mac and wakes it for a few seconds at a time for
background maintenance, so one long sleep shows up as many short gaps. The
detector accumulates them and allows at most one alert per cooldown window,
reporting the total time asleep since the last alert.
"""

from __future__ import annotations

import time
from collections.abc import Callable


class SleepDetector:
    def __init__(
        self,
        threshold_s: float = 120,
        alert_cooldown_s: float = 3600,
        wall: Callable[[], float] = time.time,
        mono: Callable[[], float] = time.monotonic,
    ) -> None:
        self._threshold = threshold_s
        self._cooldown = alert_cooldown_s
        self._wall = wall
        self._mono = mono
        self._last_wall = wall()
        self._last_mono = mono()
        self._last_alert_wall: float | None = None
        self.unreported_s: float = 0.0   # time asleep not yet included in an alert
        self.wakes: int = 0              # sleep gaps folded into unreported_s

    def check(self) -> float:
        """Measure sleep since the previous call. Returns seconds asleep (0 if none).

        Gaps shorter than the threshold are ignored (scheduler jitter, NTP nudges).
        """
        wall, mono = self._wall(), self._mono()
        slept = (wall - self._last_wall) - (mono - self._last_mono)
        self._last_wall, self._last_mono = wall, mono
        if slept < self._threshold:
            return 0.0
        self.unreported_s += slept
        self.wakes += 1
        return slept

    def should_alert(self) -> bool:
        """True if there is unreported sleep and the cooldown has passed."""
        if self.unreported_s <= 0:
            return False
        if self._last_alert_wall is None:
            return True
        return self._wall() - self._last_alert_wall >= self._cooldown

    def discard(self) -> None:
        """Drop unreported sleep without alerting (e.g. it happened outside trading hours)."""
        self.unreported_s = 0.0
        self.wakes = 0

    def mark_alerted(self) -> tuple[float, int]:
        """Reset the unreported total; returns (seconds asleep, wake count) just reported."""
        reported = (self.unreported_s, self.wakes)
        self.unreported_s = 0.0
        self.wakes = 0
        self._last_alert_wall = self._wall()
        return reported
