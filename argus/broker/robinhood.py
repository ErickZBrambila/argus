"""Robinhood broker connector.

Live mode uses robin_stocks; paper mode simulates orders locally.
"""

from __future__ import annotations

import json
import logging
import pathlib
import re
import threading
import time
import uuid
from dataclasses import dataclass, field

import pyotp
from pydantic import SecretStr

logger = logging.getLogger(__name__)

CRYPTO_SYMBOLS = {"BTC", "ETH", "DOGE", "SOL", "LTC", "BCH", "ETC"}

_YF_CRYPTO = {s: f"{s}-USD" for s in CRYPTO_SYMBOLS}  # yfinance ticker map

_SYMBOL_RE = re.compile(r"^[A-Z0-9.]{1,10}$")


def _validated_symbol(symbol: str) -> str:
    s = symbol.strip().upper()
    if not _SYMBOL_RE.fullmatch(s):
        raise ValueError(f"Rejected symbol: {symbol!r}")
    return s


_VALID_SPANS = frozenset({"day", "week", "month", "3month", "year", "5year"})
_VALID_INTERVALS = frozenset({"5minute", "10minute", "hour", "day", "week"})

# robin_stocks uses a single global session. Only the first RobinhoodBroker
# in a process should call rh.login() — subsequent instances reuse the session.
_rh_session_active: bool = False
_keepalive_started: bool = False  # only one keep-alive thread per process

# ── Login retry gate (shared by every caller in the process) ────────────────
# A fresh Robinhood login needs approval in the phone app. Hammering the login
# endpoint gets the approval check rate-limited (HTTP 429), after which even an
# approved login fails. So: one attempt at a time, exponential backoff between
# attempts, and a hard stop after _REAUTH_MAX_ATTEMPTS until Argus is restarted.
_REAUTH_MAX_ATTEMPTS = 4             # attempt 1, then 5m, 10m, 20m → halt
_reauth_lock = threading.Lock()
_reauth_fail_count: int = 0
_reauth_next_allowed: float = 0.0    # time.monotonic() deadline
_reauth_halted: bool = False


def auth_status() -> dict:
    """Snapshot of the login retry gate, for alerts and the dashboard."""
    return {
        "session_active": _rh_session_active,
        "fail_count": _reauth_fail_count,
        "halted": _reauth_halted,
        "retry_in_s": max(0, int(_reauth_next_allowed - time.monotonic())),
    }


def _record_login_failure() -> None:
    global _reauth_fail_count, _reauth_next_allowed, _reauth_halted
    _reauth_fail_count += 1
    if _reauth_fail_count >= _REAUTH_MAX_ATTEMPTS:
        _reauth_halted = True
        logger.error(
            "Robinhood login failed %d times — no more automatic retries. "
            "Approve the login in the Robinhood app, then run `make restart`.",
            _reauth_fail_count,
        )
        return
    backoff_min = min(60, 5 * (2 ** (_reauth_fail_count - 1)))
    _reauth_next_allowed = time.monotonic() + backoff_min * 60
    logger.warning(
        "Robinhood login failed (attempt %d/%d) — next try in %dm",
        _reauth_fail_count, _REAUTH_MAX_ATTEMPTS, backoff_min,
    )


def _record_login_success() -> None:
    global _reauth_fail_count, _reauth_next_allowed, _reauth_halted
    _reauth_fail_count = 0
    _reauth_next_allowed = 0.0
    _reauth_halted = False


def spendable_buying_power(profile: dict) -> float:
    """Real spendable cash for an account profile from /accounts/{number}/.

    On margin-type accounts the top-level "buying_power" can be far above what
    Robinhood will let you spend (Dec 2026: $7,363.90 reported vs $1,224.72 cash,
    margin_limit 0), so every buy was rejected ("You can only purchase N shares").
    margin_balances.overnight_buying_power / day_trade_buying_power are the real
    limits; take the smallest figure available.
    """
    def _num(v) -> float | None:
        try:
            return float(v) if v not in (None, "") else None
        except (TypeError, ValueError):
            return None

    candidates = [_num(profile.get("buying_power"))]
    mb = profile.get("margin_balances")
    if isinstance(mb, dict):
        candidates += [_num(mb.get("overnight_buying_power")), _num(mb.get("day_trade_buying_power"))]
    values = [v for v in candidates if v is not None]
    if not values:
        values = [_num(profile.get("cash_available_for_withdrawal")) or 0.0]
    return max(0.0, min(values))


@dataclass
class OrderResult:
    order_id: str
    symbol: str
    side: str
    quantity: float
    price: float
    filled: bool
    paper: bool
    raw: dict = field(default_factory=dict)


class RobinhoodBroker:
    def __init__(
        self,
        username: str,
        password: SecretStr | str,
        mfa_secret: SecretStr | str = "",
        paper: bool = True,
        account_number: str = "",
    ) -> None:
        self.username = username
        self._password = password if isinstance(password, SecretStr) else SecretStr(password)
        self._mfa_secret: SecretStr | None = (
            (mfa_secret if isinstance(mfa_secret, SecretStr) else SecretStr(mfa_secret))
            if mfa_secret
            else None
        )
        self.paper = paper
        self.account_number = account_number or ""
        self._paper_positions: dict[str, dict] = {}
        self._paper_equity = 10_000.0
        self._paper_lock = threading.Lock()
        # Persist path keyed by account number so multi-account paper states don't collide
        _acct_suffix = f"_{account_number}" if account_number else ""
        self._paper_state_path = pathlib.Path(__file__).parent.parent.parent / f"paper_state{_acct_suffix}.json"
        self._paper_load()

        if not paper:
            # Non-fatal: if login fails, Argus still starts (dashboard up, alert
            # sent) and the tick loop retries through the gated reauth().
            self._gated_login(initial=True)
        else:
            # Login even in paper mode — Robinhood requires auth for crypto
            # historicals. Non-fatal: if credentials are missing, equity data
            # still works and crypto degrades gracefully.
            try:
                self._login()
            except Exception:
                logger.warning(
                    "Robinhood login failed in paper mode; "
                    "crypto historicals will be unavailable"
                )

    # ── Auth ────────────────────────────────────────────────────────────────

    @property
    def _logged_in(self) -> bool:
        # robin_stocks has one session per process, so login state is
        # process-wide too — every broker instance sees the same answer.
        return _rh_session_active

    @_logged_in.setter
    def _logged_in(self, value: bool) -> None:
        global _rh_session_active
        _rh_session_active = value

    def _gated_login(self, initial: bool = False) -> bool:
        """Attempt a login through the shared retry gate. Never raises.

        Returns True if the session is live afterwards. Returns False without
        touching Robinhood when another attempt is in flight, the backoff
        window has not passed, or retries are halted.
        """
        if _rh_session_active and initial:
            logger.info("Robinhood session reused (already logged in)")
            return True
        if _reauth_halted:
            return False
        if time.monotonic() < _reauth_next_allowed:
            return False
        if not _reauth_lock.acquire(blocking=False):
            logger.info("Robinhood login already in progress — not starting another")
            return False
        try:
            # Another thread may have logged in while we waited for the lock.
            if _rh_session_active and initial:
                return True
            try:
                self._login()
            except Exception as exc:
                logger.error("Robinhood login attempt failed: %s", exc)
                _record_login_failure()
                return False
            _record_login_success()
            return True
        finally:
            _reauth_lock.release()

    def _login(self) -> None:
        global _rh_session_active
        # robin_stocks has a single global session — only login once per process.
        # Repeated rh.login() calls within the same 30s TOTP window hit the same
        # MFA code, causing Robinhood to reject the repeated authentication.
        if _rh_session_active:
            self._logged_in = True
            logger.info("Robinhood session reused (already logged in)")
            return
        try:
            import robin_stocks.robinhood as rh
            import robin_stocks.robinhood.authentication as _rh_auth

            # robin_stocks raises TimeoutError("...Assuming login approved...") when the
            # workflow-status confirmation step times out, even though the user DID approve
            # in the app. Patch _validate_sherrif_id to swallow that TimeoutError so the
            # outer rh.login() proceeds to re-attempt the POST with the approved session.
            _orig_validate = _rh_auth._validate_sherrif_id

            def _patched_validate(device_token, workflow_id):
                try:
                    _orig_validate(device_token, workflow_id)
                except TimeoutError as _te:
                    logger.info("Device approval timeout (%s) — assuming approved, continuing login", _te)

            _rh_auth._validate_sherrif_id = _patched_validate

            mfa_code: str | None = None
            if self._mfa_secret:
                mfa_code = pyotp.TOTP(self._mfa_secret.get_secret_value()).now()
                self._mfa_secret = None    # clear from memory immediately

            try:
                rh.login(
                    self.username,
                    self._password.get_secret_value(),
                    mfa_code=mfa_code,
                    store_session=True,
                )
            finally:
                _rh_auth._validate_sherrif_id = _orig_validate  # always restore
            # rh.login() can fail silently (prints a message, returns None) especially
            # during the device-approval challenge flow. Verify the session is live by
            # checking the Authorization header on the shared session object.
            from robin_stocks.robinhood import globals as _rh_globals
            _session = getattr(_rh_globals, "SESSION", None)
            _auth = (_session.headers.get("Authorization") if _session else None)
            if not _auth:
                raise RuntimeError(
                    "rh.login() completed but session has no Authorization header — "
                    "likely a Robinhood auth rejection (wrong credentials or device approval pending)"
                )
            self._logged_in = True
            _rh_session_active = True
            logger.info("Robinhood login successful")
            self._start_keepalive()
        except Exception as exc:
            logger.error("Robinhood login failed: %s", exc)
            raise

    def logout(self) -> None:
        global _rh_session_active
        if self._logged_in:
            try:
                import robin_stocks.robinhood as rh
                rh.logout()
                self._logged_in = False
                _rh_session_active = False
            except Exception as exc:
                logger.warning("Logout error: %s", exc)

    def session_alive(self) -> bool:
        """Quick check — returns False if the session token is missing or a test call 401s."""
        if not self._logged_in or self.paper:
            return self.paper  # paper brokers are always "alive"
        try:
            import robin_stocks.robinhood as rh
            from robin_stocks.robinhood import globals as _rh_globals
            _session = getattr(_rh_globals, "SESSION", None)
            if not _session or not _session.headers.get("Authorization"):
                return False
            result = rh.profiles.load_portfolio_profile(account_number=self.account_number or None)
            return result is not None
        except Exception:
            return False

    def reauth(self) -> bool:
        """Re-authenticate after a session expiry. Returns True if the session is now live."""
        global _rh_session_active
        if self.paper:
            return True
        # Cheap pre-checks so callers in backoff/halt don't log noise or touch Robinhood.
        if _reauth_halted or time.monotonic() < _reauth_next_allowed or _reauth_lock.locked():
            return False
        logger.warning("Robinhood session expired — re-authenticating")
        _rh_session_active = False
        # Re-fetch MFA secret from keychain (it was cleared from memory after first login)
        try:
            from argus.secrets import get_secret
            mfa_raw = get_secret("ROBINHOOD_MFA_SECRET")
            if mfa_raw:
                self._mfa_secret = SecretStr(mfa_raw)
        except Exception as exc:
            logger.debug("Could not re-fetch MFA secret: %s", exc)
        ok = self._gated_login()
        if ok:
            logger.info("Robinhood re-authentication successful")
        return ok

    def _start_keepalive(self) -> None:
        """Ping Robinhood every 45 min to prevent session expiry."""
        global _keepalive_started
        if _keepalive_started or self.paper:
            return
        _keepalive_started = True

        def _loop() -> None:
            import time

            import robin_stocks.robinhood as rh
            while True:
                time.sleep(45 * 60)
                try:
                    rh.profiles.load_account_profile()
                    logger.debug("Robinhood session keep-alive ping OK")
                except Exception as exc:
                    logger.warning("Keep-alive ping failed — triggering reauth: %s", exc)
                    self.reauth()

        t = threading.Thread(target=_loop, daemon=True, name="rh-keepalive")
        t.start()
        logger.info("Robinhood session keep-alive started (45 min interval)")

    # ── Market data ─────────────────────────────────────────────────────────

    def get_price(self, symbol: str) -> float:
        symbol = _validated_symbol(symbol)
        price = self._live_get_price(symbol) if not self.paper else self._paper_get_price(symbol)
        if price <= 0:
            raise ValueError(f"Price for {symbol} is not positive: {price}")
        return price

    def _live_get_price(self, symbol: str) -> float:
        import robin_stocks.robinhood as rh

        if symbol in CRYPTO_SYMBOLS:
            data = rh.crypto.get_crypto_quote(symbol)
            return float(data["mark_price"])
        data = rh.stocks.get_latest_price(symbol)
        return float(data[0])

    def _paper_load(self) -> None:
        try:
            if not self._paper_state_path.exists():
                return
            data = json.loads(self._paper_state_path.read_text())
            self._paper_equity    = float(data.get("equity", 10_000.0))
            self._paper_positions = {
                sym: {
                    "qty": float(p["qty"]),
                    "avg_price": float(p["avg_price"]),
                    "stop_loss": float(p["stop_loss"]) if p.get("stop_loss") is not None else None,
                }
                for sym, p in data.get("positions", {}).items()
            }
            logger.info("[PAPER] Restored state: equity=$%.2f, %d position(s)",
                        self._paper_equity, len(self._paper_positions))
        except Exception as exc:
            logger.warning("[PAPER] Could not load paper state: %s", exc)

    def _paper_save(self) -> None:
        """Must be called with _paper_lock held."""
        try:
            self._paper_state_path.write_text(json.dumps({
                "equity":    round(self._paper_equity, 6),
                "positions": {
                    sym: {
                        "qty": round(p["qty"], 8),
                        "avg_price": round(p["avg_price"], 6),
                        "stop_loss": round(p["stop_loss"], 6) if p.get("stop_loss") is not None else None,
                    }
                    for sym, p in self._paper_positions.items()
                },
            }))
        except Exception as exc:
            logger.debug("[PAPER] Could not save paper state: %s", exc)

    def set_paper_stop_loss(self, symbol: str, stop_price: float) -> None:
        """Set the stop-loss price on an open paper position and persist it."""
        with self._paper_lock:
            if symbol in self._paper_positions:
                self._paper_positions[symbol]["stop_loss"] = stop_price
                self._paper_save()

    def _paper_get_price(self, symbol: str) -> float:
        try:
            return self._live_get_price(symbol)
        except Exception:
            pass
        # Fallback to yfinance when Robinhood is unavailable
        try:
            import yfinance as yf
            ticker = f"{symbol}-USD" if symbol in CRYPTO_SYMBOLS else symbol
            t = yf.Ticker(ticker)
            info = t.fast_info
            px = float(info.last_price or info.previous_close or 0)
            if px > 0:
                return px
        except Exception:
            pass
        raise RuntimeError(f"Cannot determine price for {symbol} in paper mode")

    def get_portfolio_equity(self) -> float:
        if self.paper:
            with self._paper_lock:
                # cash remaining + full market value of open positions
                return self._paper_equity + self._paper_position_value_unsafe()
        return self._live_equity()

    def get_crypto_equity(self) -> dict:
        """Return USD value of all crypto holdings plus a per-coin breakdown.

        Crypto is not account-scoped in Robinhood — call this once per process,
        not once per account, to avoid double-counting.

        Returns: {"total_usd": float, "total_cost": float, "positions": [{"symbol", "qty", "price", "value", "cost"}]}
        """
        if not self._logged_in:
            return {"total_usd": 0.0, "total_cost": 0.0, "positions": []}
        try:
            import robin_stocks.robinhood as rh
            holdings = rh.crypto.get_crypto_positions() or []

            # Try MCP for authoritative cost bases; fall back to robin_stocks fields
            mcp_costs: dict[str, float] = {}
            if self.account_number:
                try:
                    from argus.broker.robinhood_mcp import get_crypto_cost_basis as _gcb
                    mcp_costs = _gcb(self.account_number)
                except Exception as _mcp_exc:
                    logger.debug("MCP crypto cost basis unavailable: %s", _mcp_exc)

            breakdown = []
            total = 0.0
            total_cost = 0.0
            for item in holdings:
                sym = item.get("currency", {}).get("code", "")
                qty = float(item.get("quantity", 0))
                if not sym or qty < 1e-8:
                    continue
                # MCP cost basis is most accurate; fall back through robin_stocks fields
                cost = mcp_costs.get(sym.upper(), 0.0)
                if cost == 0:
                    cb = item.get("cost_bases", [{}])[0]
                    cost = float(cb.get("direct_cost_basis", 0) or 0)
                if cost == 0:
                    tax_lots = item.get("tax_lot_cost_bases", [{}])
                    cost = float(tax_lots[0].get("clearing_book_cost_basis", 0)) if tax_lots else 0.0
                try:
                    price = self._live_get_price(sym)
                except Exception:
                    price = cost / qty if qty else 0.0
                value = price * qty
                total += value
                total_cost += cost
                breakdown.append({"symbol": sym, "qty": qty, "price": price, "value": value, "cost": cost})
            return {"total_usd": round(total, 2), "total_cost": round(total_cost, 2), "positions": breakdown}
        except Exception as exc:
            logger.warning("Could not fetch crypto equity: %s", exc)
            return {"total_usd": 0.0, "total_cost": 0.0, "positions": []}

    def _live_equity(self) -> float:
        import robin_stocks.robinhood as rh
        acct = self.account_number or None
        profile = rh.profiles.load_portfolio_profile(account_number=acct)
        # Use extended-hours equity when available (after-hours positions are marked to market)
        eq = profile.get("extended_hours_equity") or profile.get("equity") or 0
        return float(eq)

    def get_buying_power(self) -> float:
        """Return spendable cash (buying power) for this account — not total equity."""
        if self.paper:
            with self._paper_lock:
                return self._paper_equity
        try:
            import robin_stocks.robinhood as rh
            acct = self.account_number or None
            profile = rh.profiles.load_account_profile(account_number=acct)
            return spendable_buying_power(profile)
        except Exception as exc:
            # Never fall back to equity: it includes positions and would over-size buys.
            logger.warning("Could not read buying power (%s) — treating as $0", exc)
            return 0.0

    def _paper_position_value_unsafe(self) -> float:
        """Return total market value of all open positions. Must be called with _paper_lock held."""
        # Snapshot positions first so we can release the lock before network calls
        snapshot = dict(self._paper_positions)
        total = 0.0
        for sym, pos in snapshot.items():
            try:
                price = self._live_get_price(sym)
            except Exception:
                price = pos["avg_price"]
            total += price * pos["qty"]
        return total

    def get_open_positions(self) -> dict[str, dict]:
        if self.paper:
            with self._paper_lock:
                return dict(self._paper_positions)
        return self._live_positions()

    def _live_positions(self) -> dict[str, dict]:
        import robin_stocks.robinhood as rh

        result: dict[str, dict] = {}
        acct = self.account_number or None

        # Use account-filtered positions so multi-account live mode returns correct data
        positions = rh.account.get_open_stock_positions(account_number=acct) or []
        for pos in positions:
            instrument_url = pos.get("instrument", "")
            qty = float(pos.get("quantity", 0))
            if qty <= 0:
                continue
            avg = float(pos.get("average_buy_price", 0))
            try:
                sym_data = rh.stocks.get_instrument_by_url(instrument_url, info="symbol")
                sym = (sym_data or "").strip().upper()
            except Exception:  # noqa: S112
                continue
            if sym:
                result[sym] = {"qty": qty, "avg_price": avg}

        return result

    def get_screener_symbols(self) -> list[dict]:
        """Return daily movers + upcoming earnings + 100 most popular as screener candidates.

        Each entry: {"symbol": str, "reason": str, "category": "mover"|"earnings"|"popular"}
        Requires a live authenticated session; returns [] on paper or if unauthenticated.
        """
        if self.paper or not self._logged_in:
            return []
        result: list[dict] = []
        seen: set[str] = set()
        try:
            import robin_stocks.robinhood as rh

            # Top S&P 500 movers (up and down, up to 5 each)
            for direction in ("up", "down"):
                movers = rh.markets.get_top_movers_sp500(direction) or []
                for m in movers[:5]:
                    sym = (m.get("symbol") or "").strip().upper()
                    if sym and _SYMBOL_RE.fullmatch(sym) and sym not in seen:
                        seen.add(sym)
                        pct = m.get("price_movement", {}).get("percent_change", "")
                        result.append({
                            "symbol": sym,
                            "reason": f"S&P 500 top {direction} mover {pct}%",
                            "category": "mover",
                        })
        except Exception as exc:
            logger.debug("Screener SP500 movers failed: %s", exc)

        try:
            from argus.broker.robinhood_mcp import get_popular_list_symbols

            # Top 20 overall movers on Robinhood
            top_movers = get_popular_list_symbols("Daily movers")
            for sym in top_movers[:20]:
                sym = (sym or "").strip().upper()
                if sym and _SYMBOL_RE.fullmatch(sym) and sym not in seen:
                    seen.add(sym)
                    result.append({
                        "symbol": sym,
                        "reason": "Robinhood top mover today",
                        "category": "mover",
                    })
        except Exception as exc:
            logger.debug("Screener top movers failed: %s", exc)

        try:
            from argus.broker.robinhood_mcp import get_popular_list_symbols

            # Robinhood's 100 most popular stocks (community sentiment)
            popular = get_popular_list_symbols("100 most popular")
            for sym in popular[:40]:
                sym = (sym or "").strip().upper()
                if sym and _SYMBOL_RE.fullmatch(sym) and sym not in seen:
                    seen.add(sym)
                    result.append({
                        "symbol": sym,
                        "reason": "Robinhood 100 most popular",
                        "category": "popular",
                    })
        except Exception as exc:
            logger.debug("Screener top-100 popular failed: %s", exc)

        try:
            from argus.broker.robinhood_mcp import get_earnings_upcoming

            # Upcoming earnings catalyst stocks (next 10 days, high market cap)
            earnings_syms = [e["symbol"] for e in get_earnings_upcoming(10)]
            for sym in earnings_syms[:30]:
                sym = (sym or "").strip().upper()
                if sym and _SYMBOL_RE.fullmatch(sym) and sym not in seen:
                    seen.add(sym)
                    result.append({
                        "symbol": sym,
                        "reason": "Upcoming earnings catalyst",
                        "category": "earnings",
                    })
        except Exception as exc:
            logger.debug("Screener upcoming-earnings tag failed: %s", exc)

        try:
            import datetime as _dt

            import robin_stocks.robinhood as rh

            # Per-symbol earnings check for movers already in result
            today = _dt.date.today()
            for item in result:
                sym = item["symbol"]
                if item["category"] == "earnings":
                    continue
                try:
                    earnings = rh.stocks.get_earnings(sym, info=None) or []
                    for e in earnings:
                        report = e.get("report", {})
                        date_str = report.get("date") if report else None
                        if not date_str:
                            continue
                        edate = _dt.date.fromisoformat(date_str)
                        days_out = (edate - today).days
                        if 0 <= days_out <= 7:
                            item["reason"] += f" + earnings in {days_out}d"
                            item["category"] = "earnings"
                            break
                except Exception:
                    pass
        except Exception as exc:
            logger.debug("Screener per-symbol earnings check failed: %s", exc)

        logger.info("Screener discovered %d candidates", len(result))
        return result

    def get_historical_prices(self, symbol: str, span: str = "month", interval: str = "day") -> list[dict]:
        symbol = _validated_symbol(symbol)
        if span not in _VALID_SPANS:
            raise ValueError(f"Invalid span {span!r}. Allowed: {_VALID_SPANS}")
        if interval not in _VALID_INTERVALS:
            raise ValueError(f"Invalid interval {interval!r}. Allowed: {_VALID_INTERVALS}")

        # When not authenticated, skip the Robinhood call entirely for crypto —
        # the yfinance fallback handles it without auth. Avoids a noisy warning
        # every tick when the session is unauthenticated.
        if self._logged_in:
            try:
                import robin_stocks.robinhood as rh

                if symbol in CRYPTO_SYMBOLS:
                    data = rh.crypto.get_crypto_historicals(symbol, interval=interval, span=span)
                else:
                    data = rh.stocks.get_stock_historicals(symbol, interval=interval, span=span)
                if data:
                    return data
            except Exception as exc:
                # RemoteDisconnected happens right after a session reauth — retry once
                _is_disconnect = "RemoteDisconnected" in type(exc).__name__ or "RemoteDisconnected" in str(exc)
                if _is_disconnect:
                    import time as _t
                    _t.sleep(1.5)
                    try:
                        if symbol in CRYPTO_SYMBOLS:
                            data = rh.crypto.get_crypto_historicals(symbol, interval=interval, span=span)
                        else:
                            data = rh.stocks.get_stock_historicals(symbol, interval=interval, span=span)
                        if data:
                            return data
                    except Exception as exc2:
                        exc = exc2
                # Crypto falls back to yfinance below — not actionable, keep quiet
                if symbol in CRYPTO_SYMBOLS:
                    logger.debug("Robinhood crypto historicals unavailable for %s, using yfinance: %s", symbol, exc)
                else:
                    logger.warning("Could not fetch historicals for %s: %s", symbol, exc)

        # Fallback for crypto: Yahoo Finance requires no auth
        if symbol in CRYPTO_SYMBOLS:
            return self._yf_crypto_historicals(symbol, span)
        return []

    def _yf_crypto_historicals(self, symbol: str, span: str) -> list[dict]:
        """Fetch crypto OHLCV from Yahoo Finance — no Robinhood auth needed."""
        try:
            import datetime as _dt

            import yfinance as yf
            _span_days = {
                'day': 7, 'week': 35, 'month': 35, '3month': 95,
                'year': 370, '5year': 1830,
            }
            start_date = _dt.date.today() - _dt.timedelta(days=_span_days.get(span, 95))
            end_date   = _dt.date.today() + _dt.timedelta(days=1)
            df = yf.download(
                _YF_CRYPTO.get(symbol, f"{symbol}-USD"),
                start=start_date, end=end_date, interval='1d',
                progress=False, auto_adjust=True,
            )
            if df.empty:
                return []
            # Flatten MultiIndex columns produced by yfinance
            if hasattr(df.columns, 'levels'):
                df.columns = [c[0].lower() for c in df.columns]
            else:
                df.columns = [c.lower() for c in df.columns]
            return [
                {
                    "begins_at": str(ts.date()),
                    "open_price":  str(row.get("open",  0)),
                    "close_price": str(row.get("close", 0)),
                    "high_price":  str(row.get("high",  0)),
                    "low_price":   str(row.get("low",   0)),
                    "volume":      int(row.get("volume", 0)),
                    "symbol":      symbol,
                }
                for ts, row in df.iterrows()
            ]
        except Exception as exc:
            logger.warning("Yahoo Finance fallback failed for %s: %s", symbol, exc)
            return []

    # ── Order execution ──────────────────────────────────────────────────────

    def buy(self, symbol: str, dollar_amount: float) -> OrderResult:
        symbol = _validated_symbol(symbol)
        if dollar_amount <= 0:
            raise ValueError(f"dollar_amount must be positive, got {dollar_amount}")
        price = self.get_price(symbol)    # raises if price <= 0
        qty = dollar_amount / price

        if self.paper:
            return self._paper_buy(symbol, qty, price)
        return self._live_buy(symbol, qty, price)

    def sell(self, symbol: str, quantity: float) -> OrderResult:
        symbol = _validated_symbol(symbol)
        if quantity <= 0:
            raise ValueError(f"quantity must be positive, got {quantity}")
        price = self.get_price(symbol)

        if self.paper:
            return self._paper_sell(symbol, quantity, price)
        return self._live_sell(symbol, quantity, price)

    # ── Paper order helpers ──────────────────────────────────────────────────

    def _paper_buy(self, symbol: str, qty: float, price: float) -> OrderResult:
        with self._paper_lock:
            cost = qty * price
            if cost > self._paper_equity:
                qty = self._paper_equity / price
                cost = self._paper_equity

            if symbol in self._paper_positions:
                old = self._paper_positions[symbol]
                new_qty = old["qty"] + qty
                new_avg = (old["qty"] * old["avg_price"] + qty * price) / new_qty
                self._paper_positions[symbol] = {"qty": new_qty, "avg_price": new_avg, "stop_loss": old.get("stop_loss")}
            else:
                self._paper_positions[symbol] = {"qty": qty, "avg_price": price, "stop_loss": None}

            self._paper_equity -= cost
            self._paper_save()

        order_id = str(uuid.uuid4())
        logger.info("[PAPER] BUY %s %.4f @ $%.4f", symbol, qty, price)
        return OrderResult(order_id=order_id, symbol=symbol, side="buy", quantity=qty, price=price, filled=True, paper=True)

    def _paper_sell(self, symbol: str, qty: float, price: float) -> OrderResult:
        with self._paper_lock:
            pos = self._paper_positions.get(symbol)
            if pos is None or pos["qty"] < qty:
                qty = pos["qty"] if pos else 0.0
            if qty <= 0:
                return OrderResult(order_id="", symbol=symbol, side="sell", quantity=0, price=price, filled=False, paper=True)

            proceeds = qty * price
            self._paper_equity += proceeds
            remaining = pos["qty"] - qty
            if remaining < 1e-8:
                del self._paper_positions[symbol]
            else:
                self._paper_positions[symbol]["qty"] = remaining
            self._paper_save()

        order_id = str(uuid.uuid4())
        logger.info("[PAPER] SELL %s %.4f @ $%.4f", symbol, qty, price)
        return OrderResult(order_id=order_id, symbol=symbol, side="sell", quantity=qty, price=price, filled=True, paper=True)

    # ── Live order helpers ───────────────────────────────────────────────────

    _FILL_STATES   = frozenset({"filled", "partially_filled"})
    _CANCEL_STATES = frozenset({"cancelled", "failed", "rejected"})

    def _poll_until_filled(self, order_id: str, is_crypto: bool, timeout: float = 30.0) -> dict:
        """Poll order status until filled, cancelled, or timeout. Returns last order dict."""
        import time

        import robin_stocks.robinhood as rh

        last_known: dict = {}
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            try:
                result = (
                    rh.orders.get_crypto_order_info(order_id)
                    if is_crypto
                    else rh.orders.get_stock_order_info(order_id)
                )
                if result is None:
                    logger.warning("Poll order %s returned None — will retry", order_id)
                    time.sleep(2)
                    continue
                last_known = result
                state = last_known.get("state", "")
                if state in self._FILL_STATES or state in self._CANCEL_STATES:
                    return last_known
            except Exception as exc:
                logger.warning("Poll order %s failed: %s", order_id, exc)
            time.sleep(2)
        logger.warning("Order %s did not fill within %.0fs", order_id, timeout)
        return last_known  # {} if every poll failed — callers must handle missing "state"

    def _live_buy(self, symbol: str, qty: float, price: float) -> OrderResult:
        import robin_stocks.robinhood as rh

        is_crypto = symbol in CRYPTO_SYMBOLS
        # Robinhood rejects fractional quantities with more than 8 decimal places
        qty = round(qty, 6)
        try:
            if is_crypto:
                order = rh.orders.order_buy_crypto_by_price(symbol, qty * price)
            else:
                order = rh.orders.order_buy_fractional_by_quantity(
                    symbol, qty, account_number=self.account_number or None
                )

            if order is None:
                raise RuntimeError(f"Broker returned None for BUY {symbol} — order was not submitted")

            # Log full response for every live order to diagnose poll issues
            logger.info("[LIVE] %s BUY %s raw response: %s", "Crypto" if is_crypto else "Stock", symbol, order)

            # Detect error responses — any response without an 'id' is a rejection
            if isinstance(order, dict) and "id" not in order:
                raise RuntimeError(
                    f"Robinhood rejected BUY {symbol} qty={qty:.6f} (~${qty * price:,.2f} @ ${price:,.2f}): {order}"
                )

            order_id = order.get("id", str(uuid.uuid4()))
            if order.get("state") not in self._FILL_STATES:
                order = self._poll_until_filled(order_id, is_crypto)

            # If poll failed to get a state, fall back to position check for both crypto and stocks
            if not order.get("state"):
                import time as _time
                _time.sleep(3)
                if is_crypto:
                    positions = rh.crypto.get_crypto_positions() or []
                    filled = any(
                        item.get("currency", {}).get("code", "") == symbol
                        and float(item.get("quantity", 0)) > 0
                        for item in positions
                    )
                else:
                    positions = rh.account.get_open_stock_positions(account_number=self.account_number or None) or []
                    instrument_url = (rh.stocks.get_instruments_by_symbols(symbol) or [{}])[0].get("url", "")
                    filled = bool(instrument_url) and any(
                        p.get("instrument", "") == instrument_url
                        and float(p.get("quantity", 0)) > 0
                        for p in positions
                    )
                state = "filled" if filled else "unknown"
                logger.info("[LIVE] BUY %s %.4f @ $%.4f — id=%s state=%s (position check)", symbol, qty, price, order_id, state)
                return OrderResult(order_id=order_id, symbol=symbol, side="buy", quantity=qty, price=price, filled=filled, paper=False, raw=order)

            filled = order.get("state") in self._FILL_STATES
            logger.info("[LIVE] BUY %s %.4f @ $%.4f — id=%s state=%s", symbol, qty, price, order_id, order.get("state"))
            return OrderResult(order_id=order_id, symbol=symbol, side="buy", quantity=qty, price=price, filled=filled, paper=False, raw=order)
        except Exception as exc:
            logger.error("Live buy failed for %s: %s", symbol, exc)
            raise

    def _live_sell(self, symbol: str, qty: float, price: float) -> OrderResult:
        import robin_stocks.robinhood as rh

        is_crypto = symbol in CRYPTO_SYMBOLS
        try:
            if is_crypto:
                order = rh.orders.order_sell_crypto_by_quantity(symbol, qty)
            else:
                order = rh.orders.order_sell_fractional_by_quantity(
                    symbol, qty, account_number=self.account_number or None
                )

            if order is None:
                raise RuntimeError(f"Broker returned None for SELL {symbol} — order was not submitted")

            order_id = order.get("id", str(uuid.uuid4()))
            if order.get("state") not in self._FILL_STATES:
                order = self._poll_until_filled(order_id, is_crypto)
            filled = order.get("state") in self._FILL_STATES
            logger.info("[LIVE] SELL %s %.4f @ $%.4f — id=%s state=%s", symbol, qty, price, order_id, order.get("state"))
            return OrderResult(order_id=order_id, symbol=symbol, side="sell", quantity=qty, price=price, filled=filled, paper=False, raw=order)
        except Exception as exc:
            logger.error("Live sell failed for %s: %s", symbol, exc)
            raise
