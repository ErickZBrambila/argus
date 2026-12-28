"""Risk manager: position sizing, stop-loss, PDT tracking, drawdown kill switch."""

from __future__ import annotations

import logging
from dataclasses import dataclass

logger = logging.getLogger(__name__)

# PDT limit: no more than 3 day trades in a rolling 5-business-day window
PDT_LIMIT = 3


@dataclass
class RiskDecision:
    allowed: bool
    reason: str
    dollar_amount: float = 0.0


class RiskManager:
    def __init__(
        self,
        max_position_pct: float = 0.10,
        stop_loss_pct: float = 0.05,
        max_positions: int = 5,
        daily_drawdown_limit: float = -0.05,
        crypto_daily_drawdown_limit: float = -0.15,
        pdt_aware: bool = True,
        max_position_loss_usd: float = 75.0,
    ) -> None:
        self.max_position_pct = max_position_pct
        self.stop_loss_pct = stop_loss_pct
        self.max_positions = max_positions
        self.daily_drawdown_limit = daily_drawdown_limit
        self.crypto_daily_drawdown_limit = crypto_daily_drawdown_limit
        self.pdt_aware = pdt_aware
        self.max_position_loss_usd = max_position_loss_usd

        self._kill_switch: bool = False
        self._day_trade_count: int = 0
        self._session_entry_equity: float = 0.0
        self._crypto_session_equity: float = 0.0

    # ── Kill switch ──────────────────────────────────────────────────────────

    @property
    def kill_switch_active(self) -> bool:
        return self._kill_switch

    @property
    def session_entry_equity(self) -> float:
        return self._session_entry_equity

    @property
    def day_trade_count(self) -> int:
        return self._day_trade_count

    def reset_kill_switch(self) -> None:
        self._kill_switch = False
        logger.warning("Kill switch manually reset")

    def check_drawdown(self, current_equity: float, current_crypto_equity: float = 0.0) -> bool:
        """Return True if trading should be halted (drawdown exceeded).

        Uses combined baseline (stocks + crypto at session start) vs combined
        current (stocks + crypto now) so that buying crypto with cash is neutral
        — cash leaves the stock side but crypto gains cancel it out.

        An additional crypto-only check catches a crypto crash that doesn't yet
        drag the combined portfolio past the main limit.
        """
        if self._session_entry_equity <= 0:
            return False

        # If equity reads as zero it almost certainly means an auth/fetch failure,
        # not an actual wipeout — skip the check rather than fire a false kill switch.
        if current_equity <= 0 and current_crypto_equity <= 0:
            logger.warning(
                "check_drawdown skipped — equity read as zero (likely auth failure, not real loss)"
            )
            return False

        combined_baseline = self._session_entry_equity + self._crypto_session_equity
        combined_current = current_equity + current_crypto_equity
        combined_drawdown = (combined_current - combined_baseline) / combined_baseline
        if combined_drawdown <= self.daily_drawdown_limit:
            if not self._kill_switch:
                self._kill_switch = True
                logger.critical(
                    "KILL SWITCH TRIGGERED — portfolio drawdown %.2f%% exceeded limit %.2f%%",
                    combined_drawdown * 100,
                    self.daily_drawdown_limit * 100,
                )
            return True

        if self._crypto_session_equity > 0 and current_crypto_equity > 0:
            crypto_drawdown = (
                (current_crypto_equity - self._crypto_session_equity)
                / self._crypto_session_equity
            )
            if crypto_drawdown <= self.crypto_daily_drawdown_limit:
                if not self._kill_switch:
                    self._kill_switch = True
                    logger.critical(
                        "KILL SWITCH TRIGGERED — crypto drawdown %.2f%% exceeded limit %.2f%%",
                        crypto_drawdown * 100,
                        self.crypto_daily_drawdown_limit * 100,
                    )
                return True

        return False

    def set_session_equity(self, equity: float) -> None:
        self._session_entry_equity = equity

    def set_crypto_session_equity(self, equity: float) -> None:
        self._crypto_session_equity = equity

    # ── Buy approval ─────────────────────────────────────────────────────────

    def approve_buy(
        self,
        symbol: str,
        current_equity: float,
        current_positions: dict,
        from_db_day_trades: int = 0,
    ) -> RiskDecision:
        if self._kill_switch:
            return RiskDecision(False, "Kill switch active — daily drawdown limit hit")

        # Do NOT call check_drawdown here — it would set the kill switch silently
        # with no DB persistence or ntfy alert. The real drawdown guard runs in
        # _tick_account before any symbol processing.

        if symbol in current_positions:
            return RiskDecision(False, f"Already holding {symbol}")

        if len(current_positions) >= self.max_positions:
            return RiskDecision(False, f"Max concurrent positions ({self.max_positions}) reached")

        if self.pdt_aware:
            total_day_trades = from_db_day_trades + self._day_trade_count
            if total_day_trades >= PDT_LIMIT:
                return RiskDecision(
                    False,
                    f"PDT limit: {total_day_trades} day trades in rolling 5-day window (limit {PDT_LIMIT})",
                )

        dollar_amount = current_equity * self.max_position_pct
        if dollar_amount < 1.0:
            return RiskDecision(False, "Insufficient equity for minimum position")

        return RiskDecision(True, "Risk checks passed", dollar_amount)

    # ── Stop-loss check ──────────────────────────────────────────────────────

    def should_stop_loss(
        self,
        symbol: str,
        entry_price: float,
        current_price: float,
        position_qty: float = 0.0,
        atr: float | None = None,
        highest_since_entry: float | None = None,
        atr_multiplier: float = 2.5,
    ) -> bool:
        if entry_price <= 0:
            return False

        # ATR trailing stop: trails below the highest close since entry.
        # Hard floor = entry × (1 - stop_loss_pct) so a true crash always stops out.
        # Use whichever stop price is higher (more protective).
        floor_stop = entry_price * (1 - self.stop_loss_pct)
        if atr and atr > 0 and highest_since_entry and highest_since_entry > 0:
            atr_stop = highest_since_entry - (atr_multiplier * atr)
            stop_price = max(atr_stop, floor_stop)
            method = f"ATR-trailing (ATR={atr:.4f} high={highest_since_entry:.4f} stop={stop_price:.4f})"
        else:
            stop_price = floor_stop
            method = f"fixed {self.stop_loss_pct*100:.0f}% (stop={stop_price:.4f})"

        if current_price <= stop_price:
            drop = (current_price - entry_price) / entry_price
            logger.warning(
                "Stop-loss triggered for %s: entry=%.4f current=%.4f drop=%.2f%% — %s",
                symbol, entry_price, current_price, drop * 100, method,
            )
            return True

        # Hard dollar loss cap — catches gap-downs that blow past the % stop
        dollar_loss = (entry_price - current_price) * position_qty if position_qty > 0 else 0.0
        if self.max_position_loss_usd > 0 and dollar_loss >= self.max_position_loss_usd:
            logger.warning(
                "Max-loss cap triggered for %s: entry=%.4f current=%.4f loss=$%.2f (cap=$%.2f)",
                symbol, entry_price, current_price, dollar_loss, self.max_position_loss_usd,
            )
            return True

        return False

    # ── PDT tracking ─────────────────────────────────────────────────────────

    def record_day_trade(self) -> None:
        """Call this when a position is opened AND closed on the same trading day."""
        self._day_trade_count += 1
        logger.info("Day trade recorded. Session count: %d", self._day_trade_count)

    def reset_day_trade_count(self) -> None:
        self._day_trade_count = 0

    # ── Stop-loss price calculator ───────────────────────────────────────────

    def stop_loss_price(
        self,
        entry_price: float,
        atr: float | None = None,
        highest_since_entry: float | None = None,
        atr_multiplier: float = 2.5,
    ) -> float:
        floor_stop = entry_price * (1 - self.stop_loss_pct)
        if atr and atr > 0 and highest_since_entry and highest_since_entry > 0:
            atr_stop = highest_since_entry - (atr_multiplier * atr)
            return max(atr_stop, floor_stop)
        return floor_stop

    # ── Position size calculator ─────────────────────────────────────────────

    def position_dollar_size(self, portfolio_equity: float) -> float:
        return max(0.0, portfolio_equity * self.max_position_pct)
