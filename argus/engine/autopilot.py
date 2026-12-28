"""Argus autopilot — main orchestration loop."""

from __future__ import annotations

import collections
import datetime
import logging
import os
import signal
import threading
import time
from dataclasses import dataclass, field

from argus.agent.decision import DecisionEngine, TradeDecision
from argus.agent.decision import get_ai_status as _get_ai_status
from argus.agent.decision import get_model_info as _get_model_info
from argus.broker.robinhood import CRYPTO_SYMBOLS, RobinhoodBroker
from argus.broker.robinhood import auth_status as rh_auth_status
from argus.config import get_settings
from argus.dashboard import web as web_dashboard
from argus.dashboard.terminal import NullTerminalDashboard, TerminalDashboard
from argus.engine.earnings_guard import EarningsGuard
from argus.engine.fundamentals_cache import FundamentalsCache
from argus.engine.price_book_guard import PriceBookGuard
from argus.engine.session import get_market_session, is_market_hours
from argus.engine.tax_lot_checker import TaxLotChecker
from argus.learning.flashcards import FlashcardStore
from argus.notifications.notifier import Notifier
from argus.risk.manager import RiskManager
from argus.storage.models import (
    DailyStats,
    Signal,
    Trade,
    add_to_db_watchlist,
    count_day_trades_last_5_days,
    delete_position,
    get_db_watchlist,
    get_or_create_account_daily_stats,
    get_or_create_daily_stats,
    get_reset_baseline,
    get_sell_by_dates,
    get_session,
    get_today_day_trades,
    increment_day_trades,
    init_db,
    mark_account_kill_switch,
    upsert_position,
)
from argus.strategy.indicators import SignalEngine, SignalResult

logger = logging.getLogger(__name__)

_UTC = datetime.UTC
_RISK_ORDER = {"low": 0, "medium": 1, "high": 2}

# Symbols to watch for their FIRST bullish signal — fire a high-priority ntfy alert
# when the composite flips to bullish for the first time (new listings, IPO watchlist, etc.)
_PRIORITY_WATCH_SYMBOLS: frozenset[str] = frozenset({"SPCX"})
# Force-sell this many calendar days before the sell_by_date deadline
_SELL_BY_FORCE_DAYS = 1
# Block re-entry for this many days after a stop-loss exit on the same symbol
_STOP_LOSS_REENTRY_DAYS = 7


# Robinhood reserves a price collar (preset_percent_limit 0.05) on market-style
# fractional buys and rejects orders whose quantity × price × 1.05 exceeds buying
# power ("You can only purchase N shares"). Leave room for the collar plus 1%.
_BUY_COLLAR = 1.05
_BUY_HEADROOM = 0.99


def max_buy_amount(buying_power: float) -> float:
    """Largest dollar buy Robinhood will accept for the given buying power."""
    return max(0.0, buying_power) / _BUY_COLLAR * _BUY_HEADROOM


@dataclass
class AccountContext:
    label: str                    # "agentic" | "default"
    account_number: str
    broker: RobinhoodBroker
    risk: RiskManager
    auto_trade: bool              # False = gate medium/high risk on approval
    min_confidence: float = 0.60  # per-account AI confidence threshold
    allow_overlap: bool = False   # True = buy symbols already held by another account
    cash_reserve: float = 0.0    # USD amount kept untouchable; subtracted from deployable equity
    pending_approvals: dict = field(default_factory=dict)   # trade_id → approval info
    db_starting_equity: float = 0.0   # from DB — used for dashboard "Today P&L" display only
    # symbol → UTC datetime of last sell; prevents immediate rebuy after a sell
    sell_cooldown: dict = field(default_factory=dict)
    # symbol → UTC datetime of last stop-loss exit; prevents re-entry for _STOP_LOSS_REENTRY_DAYS
    stop_loss_cooldown: dict = field(default_factory=dict)
    crypto_enabled: bool = True       # False = skip crypto symbols entirely for this account
    rsi_floor: float = 52.0          # BUY blocked if RSI below this (lower = more aggressive)
    min_hold_hours: float = 48.0     # SELL blocked within this many hours of entry (0 = day-trade freely)


class Autopilot:
    def __init__(self) -> None:
        self._cfg = get_settings()
        self._running = False
        self._paused = False
        self._scan_interval_override: int | None = None
        self._next_scan_at: datetime.datetime | None = None
        self._current_interval: int = self._cfg.scan_interval_seconds
        self._market_session: str = "closed"
        self._current_day: datetime.date = datetime.date.today()

        # Signal debouncing + decision reuse, keyed per account: (account, symbol, holding).
        # A decision depends on that account's positions and equity, so one account must
        # never reuse another's; a change in holding forces a fresh decision.
        self._last_evaluated_signals: dict[tuple[str, str, bool], SignalResult] = {}
        self._last_decisions: dict[tuple[str, str, bool], TradeDecision] = {}
        self._last_signal_map: dict[str, SignalResult] = {}

        # API budget / billing alert state
        self._last_ai_status: dict = {"claude": "gray", "gemini": "gray"}
        self._budget_alerted_pcts: set[int] = set()  # which thresholds (80, 95) already fired
        self._budget_alert_month: str = ""            # reset thresholds on new month

        # Reauth backoff state — prevents notification spam on repeated auth failures
        # Login retry/backoff lives in argus.broker.robinhood (shared by every caller);
        # these only track which alerts were already sent during the current outage.
        self._reauth_notified: bool = False
        self._reauth_halt_notified: bool = False
        # Detects the Mac sleeping (e.g. lid closed), which silently stalls scanning.
        from argus.engine.sleep_detector import SleepDetector
        self._sleep_detector = SleepDetector()
        # Borrowed Robinhood MCP token (extra market data): alert keys already sent.
        self._mcp_alerted: set[str] = set()
        # Screener candidates: [{symbol, reason, category}] — refreshed daily at open
        self._screener_candidates: list[dict] = []
        self._screener_last_date: datetime.date = datetime.date.min

        logger.info(
            "Argus starting — mode=%s watchlist=%s",
            "PAPER" if self._cfg.paper_trade else "LIVE",
            self._cfg.watchlist,
        )

        init_db(self._cfg.database_url)

        try:
            from argus.storage.models import get_exit_only_symbols
            with get_session() as _s:
                _eos = list(get_exit_only_symbols(_s))
                _sbd = get_sell_by_dates(_s)
            web_dashboard._state["exit_only_symbols"] = _eos
            web_dashboard._state["sell_by_dates"] = _sbd
        except Exception:
            pass

        _shared_broker = RobinhoodBroker(
            username=self._cfg.robinhood_username,
            password=self._cfg.robinhood_password,
            mfa_secret=self._cfg.robinhood_mfa_secret,
            paper=self._cfg.paper_trade,
        )
        self._strategy = SignalEngine(_shared_broker)
        gemini_key = self._cfg.gemini_api_key.get_secret_value() or None
        self._decision = DecisionEngine(
            anthropic_key=self._cfg.anthropic_api_key.get_secret_value(),
            gemini_key=gemini_key,
        )

        def _make_broker(account_number: str) -> RobinhoodBroker:
            return RobinhoodBroker(
                username=self._cfg.robinhood_username,
                password=self._cfg.robinhood_password,
                mfa_secret=self._cfg.robinhood_mfa_secret,
                paper=self._cfg.paper_trade,
                account_number=account_number,
            )

        def _make_risk(stop_loss_pct: float | None = None, max_position_pct: float | None = None) -> RiskManager:
            return RiskManager(
                max_position_pct=max_position_pct or self._cfg.max_position_pct,
                stop_loss_pct=stop_loss_pct or self._cfg.stop_loss_pct,
                max_positions=self._cfg.max_positions,
                daily_drawdown_limit=self._cfg.daily_drawdown_limit,
                crypto_daily_drawdown_limit=self._cfg.crypto_daily_drawdown_limit,
                max_position_loss_usd=self._cfg.max_position_loss_usd,
            )

        self._accounts: list[AccountContext] = []

        if self._cfg.agentic_account_number:
            _agentic_stop = self._cfg.agentic_stop_loss_pct or self._cfg.stop_loss_pct
            _agentic_conf = self._cfg.agentic_min_confidence or self._cfg.min_confidence
            _agentic_max_pos = self._cfg.agentic_max_position_pct or self._cfg.max_position_pct
            self._accounts.append(AccountContext(
                label="agentic",
                account_number=self._cfg.agentic_account_number,
                broker=_make_broker(self._cfg.agentic_account_number),
                risk=_make_risk(stop_loss_pct=_agentic_stop, max_position_pct=_agentic_max_pos),
                auto_trade=True,
                min_confidence=_agentic_conf,
                allow_overlap=True,
                cash_reserve=self._cfg.agentic_cash_reserve,
                crypto_enabled=False,
                rsi_floor=self._cfg.agentic_rsi_floor or 46.0,
                min_hold_hours=0.0,
            ))

        if self._cfg.default_account_number:
            _default_stop = self._cfg.default_stop_loss_pct or self._cfg.stop_loss_pct
            _default_conf = self._cfg.default_min_confidence or self._cfg.min_confidence
            self._accounts.append(AccountContext(
                label="default",
                account_number=self._cfg.default_account_number,
                broker=_make_broker(self._cfg.default_account_number),
                risk=_make_risk(stop_loss_pct=_default_stop),
                auto_trade=True,
                min_confidence=_default_conf,
                allow_overlap=False,
                cash_reserve=self._cfg.default_cash_reserve,
            ))

        if not self._accounts:
            self._accounts.append(AccountContext(
                label="main",
                account_number="",
                broker=_shared_broker,
                risk=_make_risk(),
                auto_trade=True,
            ))

        self._notifier = Notifier(
            notify_email=self._cfg.notify_email,
            smtp_host=self._cfg.smtp_host,
            smtp_port=self._cfg.smtp_port,
            smtp_user=self._cfg.smtp_user,
            smtp_password=self._cfg.smtp_password,
            twilio_account_sid=self._cfg.twilio_account_sid,
            twilio_auth_token=self._cfg.twilio_auth_token,
            twilio_from=self._cfg.twilio_from,
            twilio_to=self._cfg.twilio_to,
            slack_bot_token=self._cfg.slack_bot_token,
            slack_channel=self._cfg.slack_channel,
            discord_webhook_url=self._cfg.discord_webhook_url,
            ntfy_url=self._cfg.ntfy_url,
            public_url=(
                f"http://{self._cfg.web_public_host}:{self._cfg.web_port}"
                if self._cfg.web_public_host
                else f"http://localhost:{self._cfg.web_port}"
            ),
            dashboard_token=self._cfg.dashboard_token,
        )
        self._terminal = (
            NullTerminalDashboard()
            if os.environ.get("ARGUS_NO_TERMINAL")
            else TerminalDashboard()
        )
        self._flashcards = FlashcardStore()
        # Argus 2.0 Phase 1 — market regime classifier (log-only, no decisions).
        from argus.engine.regime import CassandraAgent
        self._cassandra = CassandraAgent()
        self._scheduler = None  # APScheduler BackgroundScheduler, created in run()
        self._earnings_guard = EarningsGuard()
        self._fundamentals = FundamentalsCache()
        self._tax_lots = TaxLotChecker()
        self._price_book = PriceBookGuard()
        self._recent_trades: collections.deque = collections.deque(maxlen=200)
        self._latest_signals: list[dict] = []
        self._first_signal_sent: set[str] = set()  # priority symbols that already fired first-signal alert
        self._warmup_done = False  # suppress first-scan notifications until one full tick completes
        # Cache: label → {"equity": float, "positions": dict} — refreshed each tick
        self._account_cache: dict[str, dict] = {}
        # Price cache: symbol → last known price — populated inside the tick thread,
        # consumed by _update_dashboard in the main thread to avoid blocking network calls.
        self._price_cache: dict[str, float] = {}
        # Crypto equity cache — populated inside the tick thread (protected by 90s timeout),
        # consumed by _update_dashboard and _tick_account to avoid live calls in the main thread.
        self._crypto_equity_cache: dict = {"total_usd": 0.0, "total_cost": 0.0, "positions": []}
        self._last_ai_vote: dict = {}
        self._ticks_since_vote = 999
        # Official realized P&L from Robinhood MCP — keyed by account label
        self._realized_pnl: dict[str, dict] = {}
        self._realized_pnl_tick = 0  # fetch on first tick, then every 120 ticks (~2h)

        for acct in self._accounts:
            logger.info(
                "Account [%s] %s — auto=True, large-trade approval threshold=$%.0f",
                acct.label, acct.account_number or "(default)", self._cfg.large_trade_threshold,
            )

    # ── Lifecycle ────────────────────────────────────────────────────────────

    def run(self) -> None:
        self._running = True
        signal.signal(signal.SIGINT, self._shutdown)
        if hasattr(signal, "SIGTERM"):  # not available on Windows
            signal.signal(signal.SIGTERM, self._shutdown)

        # 1. Load watchlist from DB (persistent) or .env (fallback)
        with get_session() as session:
            db_wl = get_db_watchlist(session)
        
        if db_wl:
            logger.info("Loaded persistent watchlist from database: %s", db_wl)
            final_wl = db_wl
        else:
            final_wl = self._cfg.watchlist
            logger.info("Database watchlist empty, seeding from .env: %s", final_wl)
            with get_session() as session:
                for s in final_wl:
                    add_to_db_watchlist(session, s)

        self._position_sync_done = False  # retry in tick loop once session is ready

        web_dashboard.register_autopilot(self)
        web_dashboard.register_notifier(self._notifier)
        web_dashboard.set_watchlist_base(final_wl)
        web_dashboard.prefill_state({
            "paper_trade": self._cfg.paper_trade,
            "equity_goal": self._cfg.equity_goal,
        })

        web_dashboard.register_chart_source(
            lambda sym, span="3month", interval="day": self._strategy.get_annotated_chart(sym, span=span, interval=interval)
        )

        try:
            import robin_stocks.robinhood as _rh

            def _rh_search(q: str) -> list[dict]:
                instruments = _rh.stocks.find_instrument_data(q) or []
                seen: set[str] = set()
                results = []
                for inst in instruments:
                    sym = inst.get("symbol", "")
                    if not sym or sym in seen:
                        continue
                    seen.add(sym)
                    results.append({
                        "symbol": sym,
                        "name": inst.get("simple_name") or inst.get("name") or "",
                    })
                    if len(results) >= 6:
                        break
                return results

            web_dashboard.register_search(_rh_search)
        except Exception:
            pass

        # Register AI investigation function (Claude + Gemini ensemble)
        _anthropic_key = self._cfg.anthropic_api_key.get_secret_value()
        _gemini_key    = self._cfg.gemini_api_key.get_secret_value() if self._cfg.gemini_api_key else ""
        if _anthropic_key:
            def _make_investigate_fn(anthropic_key: str, gemini_key: str):
                import concurrent.futures as _cf
                import json as _json
                import re as _re

                import anthropic as _ant

                _claude_client = _ant.Anthropic(api_key=anthropic_key, timeout=45.0)
                _gemini_client = None
                if gemini_key and self._cfg.gemini_enabled:
                    try:
                        from google import genai as _genai
                        _gemini_client = _genai.Client(api_key=gemini_key)
                    except Exception as _e:
                        logger.warning("Gemini investigation init failed: %s", _e)

                def _build_prompt(symbol: str, signal_text: str, news_text: str) -> str:
                    return f"""You are a professional equity analyst. Investigate {symbol} and produce a concise trading verdict.

TECHNICAL SIGNALS:
{signal_text or "No signal data available."}

RECENT NEWS HEADLINES:
{news_text}

Respond ONLY with valid JSON matching this schema exactly:
{{
  "verdict": "string (e.g. 'Bullish — Buy dip', 'Bearish — Avoid', 'Neutral — Watch')",
  "confidence": float (0.0–1.0),
  "summary": "2–3 sentence plain-English analysis",
  "findings": ["key bullish/neutral observation", ...],
  "risks": ["key risk factor", ...],
  "timeframe": "string (e.g. '1–3 days', '1 week')"
}}
Be concise. findings and risks: 2–4 items each. No text outside the JSON."""

                def _parse(text: str) -> dict:
                    text = text.strip()
                    m = _re.search(r"```(?:json)?\s*([\s\S]*?)\s*```", text)
                    if m:
                        text = m.group(1)
                    return _json.loads(text)

                def _ask_claude(prompt: str) -> dict:
                    msg = _claude_client.messages.create(
                        model=get_settings().claude_model, max_tokens=700,
                        messages=[{"role": "user", "content": prompt}],
                    )
                    try:
                        from argus.dashboard.token_tracker import record_claude
                        u = msg.usage
                        record_claude(u.input_tokens, u.output_tokens,
                                      getattr(u, "cache_read_input_tokens", 0))
                    except Exception:
                        pass
                    return _parse(msg.content[0].text)

                def _ask_gemini(prompt: str) -> dict:
                    from google.genai import types as _gt
                    resp = _gemini_client.models.generate_content(
                        model="gemini-2.5-flash", contents=prompt,
                        config=_gt.GenerateContentConfig(
                            temperature=0.3, max_output_tokens=700,
                            thinking_config=_gt.ThinkingConfig(thinking_budget=0),
                        ),
                    )
                    return _parse(resp.text)

                def _merge(c: dict, g: dict) -> dict:
                    avg_conf = round((float(c.get("confidence", 0)) + float(g.get("confidence", 0))) / 2, 3)
                    cv, gv = c.get("verdict", ""), g.get("verdict", "")
                    cvl, gvl = cv.lower(), gv.lower()
                    both_bull    = "bull"    in cvl and "bull"    in gvl
                    both_bear    = "bear"    in cvl and "bear"    in gvl
                    both_neutral = "neutral" in cvl and "neutral" in gvl
                    if both_bull or both_bear or both_neutral:
                        verdict = cv  # consensus — no penalty
                    else:
                        verdict = f"Split — {cv} / {gv}"
                        avg_conf = round(avg_conf * 0.8, 3)  # disagreement penalty
                    # Deduplicate findings/risks
                    findings = list(dict.fromkeys(c.get("findings", []) + g.get("findings", [])))[:6]
                    risks    = list(dict.fromkeys(c.get("risks", [])    + g.get("risks", [])))[:6]
                    return {
                        "verdict":    verdict,
                        "confidence": avg_conf,
                        "summary":    f"[Claude] {c.get('summary','')}  [Gemini] {g.get('summary','')}",
                        "findings":   findings,
                        "risks":      risks,
                        "timeframe":  c.get("timeframe") or g.get("timeframe", ""),
                        "models":     "ensemble",
                    }

                def _investigate(symbol: str, signal: dict, headlines: list) -> dict:
                    if signal and isinstance(signal.get("rsi"), (int, float)):
                        signal_text = (
                            f"RSI={signal['rsi']:.1f}, "
                            f"MACD_hist={signal.get('macd_hist', 0):.4f}, "
                            f"Composite={signal.get('composite','N/A')}, "
                            f"Price=${signal.get('price',0):.2f}, "
                            f"SMA20={signal.get('sma_20','N/A')}, "
                            f"AI_decision={signal.get('ai_action','N/A')} "
                            f"(conf={signal.get('ai_confidence',0):.0%}, "
                            f"consensus={'yes' if signal.get('ai_consensus') else 'no'})"
                        )
                    else:
                        signal_text = str(signal or "")

                    clean = [
                        h.get("headline","")[:150].replace("\n"," ").replace("\r"," ")
                        for h in (headlines or [])[:8] if h.get("headline")
                    ]
                    news_text = "\n".join(f"- {h}" for h in clean) or "No recent headlines."
                    prompt = _build_prompt(symbol, signal_text, news_text)

                    if _gemini_client:
                        with _cf.ThreadPoolExecutor(max_workers=2) as ex:
                            fc = ex.submit(_ask_claude, prompt)
                            fg = ex.submit(_ask_gemini, prompt)
                            claude_r, gemini_r = None, None
                            try:
                                claude_r = fc.result(timeout=45)
                            except Exception as e:
                                logger.warning("Claude investigation failed for %s: %s", symbol, e)
                            try:
                                gemini_r = fg.result(timeout=45)
                            except Exception as e:
                                logger.warning("Gemini investigation failed for %s: %s", symbol, e)
                        if claude_r and gemini_r:
                            return _merge(claude_r, gemini_r)
                        return claude_r or gemini_r or (_ for _ in ()).throw(RuntimeError("Both models failed"))
                    return _ask_claude(prompt)

                return _investigate

            web_dashboard.register_investigate(_make_investigate_fn(_anthropic_key, _gemini_key))

        web_thread = threading.Thread(
            target=web_dashboard.main,
            kwargs={"host": self._cfg.web_host, "port": self._cfg.web_port, "token": self._cfg.dashboard_token.get_secret_value()},
            daemon=True,
            name="argus-web",
        )
        web_thread.start()
        logger.info("Web dashboard at http://%s:%d", self._cfg.web_host, self._cfg.web_port)

        # Restore persisted approvals into account queues (survive restarts)
        persisted = web_dashboard.get_persisted_approvals()
        if persisted:
            for acct in self._accounts:
                for trade_id, info in persisted.items():
                    if info.get("account_label") == acct.label and trade_id not in acct.pending_approvals:
                        acct.pending_approvals[trade_id] = info
            logger.info("Restored %d persisted approval(s) into account queues", len(persisted))

        self._terminal.start()
        try:
            first_equity = 0.0
            for acct in self._accounts:
                try:
                    equity = acct.broker.get_portfolio_equity()
                    if not first_equity:
                        first_equity = equity
                    acct.risk.set_session_equity(equity)
                    acct.db_starting_equity = equity  # initial display baseline; overwritten by _restore_session_state
                except Exception as exc:
                    logger.error("[%s] Could not fetch initial equity: %s", acct.label, exc)
            # Set crypto baseline on every live account — crypto is not account-scoped
            # so the same value is applied to all combined drawdown checks.
            _first_live = next((a for a in self._accounts if not a.broker.paper), None)
            if _first_live:
                try:
                    _crypto_start = _first_live.broker.get_crypto_equity().get("total_usd", 0.0)
                    for _a in self._accounts:
                        if not _a.broker.paper:
                            _a.risk.set_crypto_session_equity(_crypto_start)
                    logger.info("Crypto session baseline: $%.2f", _crypto_start)
                except Exception as exc:
                    logger.warning("Could not fetch crypto session baseline: %s", exc)
            self._init_daily_stats(first_equity)
            self._restore_session_state()
            self._update_dashboard()

            self._start_scheduler()

            while self._running:
                try:
                    # Day-boundary rollover
                    today = datetime.date.today()
                    if today != self._current_day:
                        self._handle_day_rollover(today)
                        self._current_day = today

                    self._market_session = get_market_session()
                    self._check_host_sleep()
                    self._check_force_close()
                    self._check_promotions()
                    self._poll_approvals()
                    if not self._paused:
                        self._tick_with_timeout()
                    interval = self._get_interval()
                    self._current_interval = interval
                    self._next_scan_at = datetime.datetime.now(_UTC) + datetime.timedelta(seconds=interval)
                    self._update_dashboard()
                    self._check_api_alerts()
                    logger.info("Next scan in %ds [session=%s]", interval, self._market_session)
                    for _ in range(interval):
                        if not self._running:
                            break
                        time.sleep(1)
                except BaseException as exc:
                    if isinstance(exc, (SystemExit, KeyboardInterrupt)):
                        raise
                    logger.exception("Unhandled error in main loop: %s", exc)
                    for _ in range(30):
                        if not self._running:
                            break
                        time.sleep(1)
        finally:
            self._stop_scheduler()
            self._terminal.stop()
            for acct in self._accounts:
                acct.broker.logout()

    def _start_scheduler(self) -> None:
        """Start the background scheduler for Argus 2.0 periodic agents.

        Phase 1: schedules CassandraAgent at 9:20am ET, Mon–Fri. This runs on a
        separate thread and does not touch the main tick loop.
        """
        try:
            import pytz
            from apscheduler.schedulers.background import BackgroundScheduler

            self._scheduler = BackgroundScheduler(timezone=pytz.timezone("America/New_York"))
            self._scheduler.add_job(
                self._cassandra.run,
                trigger="cron",
                day_of_week="mon-fri",
                hour=9,
                minute=20,
                id="cassandra_regime",
                misfire_grace_time=3600,
                coalesce=True,
                max_instances=1,
            )
            self._scheduler.start()
            logger.info("Scheduler started — CassandraAgent scheduled 9:20am ET Mon–Fri")
        except Exception as exc:
            logger.warning("Could not start scheduler: %s", exc)
            self._scheduler = None

    def _stop_scheduler(self) -> None:
        if self._scheduler is not None:
            try:
                self._scheduler.shutdown(wait=False)
                logger.info("Scheduler stopped")
            except Exception as exc:
                logger.debug("Scheduler shutdown error: %s", exc)
            finally:
                self._scheduler = None

    def _shutdown(self, *_) -> None:
        logger.info("Shutdown signal received — stopping Argus")
        self._running = False

    def _check_api_alerts(self) -> None:
        """Fire ntfy alerts for billing errors and budget thresholds."""
        from argus.agent.decision import get_ai_status as _get_ai_status
        from argus.dashboard.token_tracker import get_summary as _tok

        # ── Reactive: billing / auth errors ──────────────────────────────────
        current_status = _get_ai_status()
        for model in ("claude", "gemini"):
            prev = self._last_ai_status.get(model, "gray")
            curr = current_status.get(model, "gray")
            if curr == "yellow" and prev != "yellow":
                logger.warning("API billing/quota alert: %s status → yellow", model)
                self._notifier.send(
                    f"[ARGUS] {model.upper()} API billing/quota issue",
                    f"The {model.title()} API is returning billing or quota errors. "
                    f"Argus is running degraded (single-model or cached decisions). "
                    f"Top up credits at {'console.anthropic.com' if model == 'claude' else 'console.cloud.google.com'}.",
                )
            elif curr == "red" and prev != "red":
                logger.error("API auth alert: %s status → red", model)
                self._notifier.send(
                    f"[ARGUS] {model.upper()} API auth error",
                    f"The {model.title()} API is returning auth errors. Check your API key.",
                )
        self._last_ai_status = current_status

        # ── Proactive: monthly budget thresholds ─────────────────────────────
        usage = _tok()
        month = usage.get("month", "")
        if month != self._budget_alert_month:
            self._budget_alerted_pcts = set()
            self._budget_alert_month = month

        monthly_cost = usage.get("monthly_cost_usd", 0.0)
        budget = self._cfg.monthly_api_budget
        if budget <= 0:
            return

        pct_used = monthly_cost / budget
        for threshold in (0.80, 0.95):
            threshold_key = int(threshold * 100)
            if pct_used >= threshold and threshold_key not in self._budget_alerted_pcts:
                self._budget_alerted_pcts.add(threshold_key)
                logger.warning("API budget alert: %.0f%% of $%.2f used ($%.4f)", threshold * 100, budget, monthly_cost)
                self._notifier.send(
                    f"[ARGUS] API budget {threshold_key}% used",
                    f"Monthly AI spend: ${monthly_cost:.2f} of ${budget:.2f} budget ({pct_used:.0%}). "
                    f"Claude: ${usage.get('claude', {}).get('cost_usd', 0):.4f} today | "
                    f"Gemini: ${usage.get('gemini', {}).get('cost_usd', 0):.4f} today. "
                    f"Increase MONTHLY_API_BUDGET in .env if needed.",
                )

    def _get_interval(self) -> int:
        if self._scan_interval_override is not None:
            return self._scan_interval_override
        return {
            "open":       self._cfg.interval_open,
            "premarket":  self._cfg.interval_premarket,
            "afterhours": self._cfg.interval_afterhours,
            "closed":     self._cfg.interval_closed,
        }.get(self._market_session, self._cfg.scan_interval_seconds)

    def _sync_positions_to_watchlist(self) -> None:
        """Add live brokerage positions to watchlist so they get scanned. Runs once per session."""
        try:
            import robin_stocks.robinhood as _rh
            synced: list[str] = []
            current_wl = set(web_dashboard.get_watchlist() or self._cfg.watchlist)
            holdings: dict = _rh.account.build_holdings() or {}
            for sym in holdings:
                sym = sym.strip().upper()
                if sym and sym not in current_wl:
                    with get_session() as session:
                        add_to_db_watchlist(session, sym)
                    web_dashboard.add_to_runtime_watchlist(sym)
                    current_wl.add(sym)
                    synced.append(sym)
            for item in (_rh.crypto.get_crypto_positions() or []):
                sym = (item.get("currency", {}).get("code") or "").strip().upper()
                qty = float(item.get("quantity", 0) or 0)
                if sym and qty > 0 and sym not in current_wl:
                    with get_session() as session:
                        add_to_db_watchlist(session, sym)
                    web_dashboard.add_to_runtime_watchlist(sym)
                    current_wl.add(sym)
                    synced.append(sym)
            self._position_sync_done = True
            if synced:
                logger.info("Auto-synced open positions to watchlist: %s", synced)
        except Exception as exc:
            logger.debug("Position sync deferred: %s", exc)

    def _refresh_screener(self) -> None:
        try:
            broker = self._accounts[0].broker
            candidates = broker.get_screener_symbols()
            if candidates:
                self._screener_candidates = candidates
                syms = [c["symbol"] for c in candidates]
                logger.info("Screener updated: %d candidates %s", len(candidates), syms)

            # Unusual options flow — scan combined watchlist + screener universe
            from argus.screener.market_intelligence import (
                get_insider_buys,
                get_unusual_options_flow,
            )
            watchlist = web_dashboard.get_watchlist() or self._cfg.watchlist
            scan_universe = list({*watchlist, *(c["symbol"] for c in self._screener_candidates)})
            flow = get_unusual_options_flow(scan_universe)
            existing = {c["symbol"] for c in self._screener_candidates}
            new_flow = [c for c in flow if c["symbol"] not in existing]
            if new_flow:
                self._screener_candidates.extend(new_flow)
                logger.info("Options flow: %d new unusual signals %s",
                            len(new_flow), [c["symbol"] for c in new_flow])

            # Insider buys — SEC EDGAR Form 4 purchases
            insider = get_insider_buys()
            existing = {c["symbol"] for c in self._screener_candidates}
            new_insider = [c for c in insider if c["symbol"] not in existing]
            if new_insider:
                self._screener_candidates.extend(new_insider)
                logger.info("Insider buys: %d new signals %s",
                            len(new_insider), [c["symbol"] for c in new_insider])

        except Exception as exc:
            logger.warning("Screener refresh failed: %s", exc)

    def set_scan_interval(self, seconds: int | None) -> None:
        self._scan_interval_override = seconds
        logger.info(
            "Scan interval %s",
            f"overridden to {int(seconds)}s" if seconds is not None else "reset to adaptive"
        )

    # ── Main tick ────────────────────────────────────────────────────────────

    _TICK_TIMEOUT = 90  # seconds — kills a hung tick before it blocks the loop

    def _tick_with_timeout(self) -> None:
        """Run _tick() in a thread so a hung HTTP call can't freeze the main loop."""
        import threading
        result: list[Exception] = []

        def _run() -> None:
            try:
                self._tick()
            except Exception as exc:
                result.append(exc)

        t = threading.Thread(target=_run, daemon=True)
        t.start()
        t.join(timeout=self._TICK_TIMEOUT)
        if t.is_alive():
            logger.error(
                "Tick timed out after %ds — a blocking call (likely yfinance or Robinhood) "
                "did not return. Skipping this cycle.",
                self._TICK_TIMEOUT,
            )
        elif result:
            raise result[0]

    def _tick(self) -> None:
        from argus.metrics import decision_cycle_seconds
        _tick_timer = decision_cycle_seconds.time()
        _tick_timer.__enter__()
        try:
            self._tick_inner()
        finally:
            _tick_timer.__exit__(None, None, None)

    # Sessions where a sleeping Mac costs trades; overnight sleep is only logged.
    _SLEEP_ALERT_SESSIONS = frozenset({"premarket", "open"})

    def _check_host_sleep(self) -> None:
        """Log every detected Mac sleep; alert (rate-limited) during trading sessions."""
        slept = self._sleep_detector.check()
        if slept:
            logger.warning(
                "Mac was asleep for %.0f min — Argus missed scans (session=%s). "
                "Keep the Mac awake: StayAwake menu bar app or `stayawake`.",
                slept / 60, self._market_session,
            )
        if self._market_session not in self._SLEEP_ALERT_SESSIONS:
            self._sleep_detector.discard()  # don't carry overnight sleep into a morning alert
            return
        if not self._sleep_detector.should_alert():
            return
        total_s, wakes = self._sleep_detector.mark_alerted()
        self._notifier.send(
            f"Mac was asleep {total_s / 60:.0f} min — Argus missed scans",
            f"The Mac slept {total_s / 60:.0f} min in total"
            + (f" across {wakes} wake-ups" if wakes > 1 else "")
            + " during market hours, so Argus wasn't scanning. Usually the lid was closed. "
            "Turn on Keep Awake in the StayAwake menu bar app (or run `stayawake`).",
        )

    _MCP_EXPIRY_WARN_HOURS = 48

    def _check_mcp_token(self) -> None:
        """Alert before the borrowed Robinhood data token expires, and once if it stops working."""
        try:
            from argus.broker.robinhood_mcp import token_status
            st = token_status()
        except Exception as exc:
            logger.debug("MCP token status check failed: %s", exc)
            return
        how_to = ("In Claude Code, run /mcp, select robinhood-trading and re-authenticate. "
                  "Argus picks up the new token within 10 minutes; no restart needed.")
        exp_key = str(st.get("expires_at_ms") or "")
        if st["state"] == "ok":
            # A token we haven't alerted on: forget alerts from the previous token/outage.
            self._mcp_alerted = {k for k in self._mcp_alerted if k.endswith(exp_key)}
            hours = st.get("hours_left")
            key = f"expiring:{exp_key}"
            if hours is not None and hours < self._MCP_EXPIRY_WARN_HOURS and key not in self._mcp_alerted:
                self._notifier.send(
                    f"Robinhood data login expires in {max(1, int(hours))}h",
                    "Argus's extra market data (indicators, analyst ratings, financials) uses the "
                    f"Robinhood login from Claude Code. {how_to}",
                )
                self._mcp_alerted.add(key)
            return
        key = f"down:{st['state']}:{exp_key}"
        if not any(k.startswith("down:") for k in self._mcp_alerted):
            self._notifier.send(
                "Robinhood data login stopped working",
                f"The borrowed Claude Code token is {st['state']}, so Argus is trading without "
                f"indicators, analyst ratings and financials. {how_to}",
            )
        self._mcp_alerted.add(key)

    def _tick_inner(self) -> None:
        self._check_mcp_token()
        # ── Session health check ─────────────────────────────────────────────
        # Run once per scan. If the Robinhood token has expired, re-auth and alert.
        _first_live = next((a for a in self._accounts if not a.broker.paper), None)
        if _first_live and not _first_live.broker.session_alive():
            # reauth() is gated: it returns False immediately while another attempt
            # is running, during backoff, or after retries are halted.
            ok = _first_live.broker.reauth()
            if not ok:
                _st = rh_auth_status()
                if _st["halted"] and not self._reauth_halt_notified:
                    self._notifier.send(
                        "Robinhood login STOPPED — action needed",
                        f"Login failed {_st['fail_count']} times, so Argus stopped retrying to avoid "
                        "Robinhood rate limits. Trading is halted. Approve the login prompt in the "
                        "Robinhood app, then run `make restart`.",
                    )
                    self._reauth_halt_notified = True
                elif _st["fail_count"] > 0 and not self._reauth_notified:
                    self._notifier.send(
                        "Robinhood login failed — trading paused",
                        "Robinhood probably wants a login approval. Open the Robinhood app and "
                        f"approve it; Argus retries in {max(1, _st['retry_in_s'] // 60)}m.",
                    )
                    self._reauth_notified = True
                return  # skip this scan entirely — no valid session
            # Successful reauth: clear alert state and brief pause
            self._reauth_notified = False
            self._reauth_halt_notified = False
            import time as _time
            _time.sleep(1.5)
        elif self._reauth_notified or self._reauth_halt_notified:
            # Session recovered elsewhere (e.g. keep-alive thread) — re-arm alerts.
            self._reauth_notified = False
            self._reauth_halt_notified = False

        # Always compute signals so the ticker and dashboard show live prices,
        # even outside market hours.  Trading only executes when the market is open.
        signals = []
        signal_map: dict[str, SignalResult] = {}

        def _compute_signal(symbol: str):
            sig = self._strategy.compute(symbol)
            if sig is not None:
                self._persist_signal(sig)
            return symbol, sig

        import concurrent.futures as _cf
        watchlist = web_dashboard.get_watchlist() or self._cfg.watchlist

        # Refresh screener once per day at market open
        today = datetime.date.today()
        if today != self._screener_last_date and is_market_hours():
            self._refresh_screener()
            self._screener_last_date = today

        # Scan watchlist + screener + MCP-injected candidates
        watchlist_set = set(watchlist)
        screener_syms = [c["symbol"] for c in self._screener_candidates
                         if c["symbol"] not in watchlist_set]
        mcp_cands = web_dashboard.get_mcp_candidates()
        mcp_syms = [c["symbol"] for c in mcp_cands
                    if c["symbol"] not in watchlist_set and c["symbol"] not in set(screener_syms)]
        all_syms = list(watchlist) + screener_syms + mcp_syms
        if mcp_syms:
            logger.info("MCP bridge: adding %d injected candidates to scan universe: %s",
                        len(mcp_syms), mcp_syms[:10])
        if not all_syms:
            return

        with _cf.ThreadPoolExecutor(max_workers=min(len(all_syms), 8), thread_name_prefix="sig") as ex:
            futures = {ex.submit(_compute_signal, sym): sym for sym in all_syms}
            for fut in _cf.as_completed(futures):
                try:
                    sym, sig = fut.result()
                    if sig is not None:
                        signal_map[sym] = sig
                except Exception as exc:
                    logger.error("Signal error for %s: %s", futures[fut], exc)

        # Lazy one-time position sync — runs once after session is proven live
        if not self._position_sync_done and signal_map:
            self._sync_positions_to_watchlist()

        # Build signals list — watchlist first, then screener, then MCP candidates
        for sym in watchlist:
            if sym in signal_map:
                signals.append(signal_map[sym].to_dict())
        for candidate in self._screener_candidates:
            sym = candidate["symbol"]
            if sym in signal_map and sym not in watchlist_set:
                d = signal_map[sym].to_dict()
                d["screener_reason"] = candidate["reason"]
                d["screener_category"] = candidate["category"]
                signals.append(d)
        for candidate in mcp_cands:
            sym = candidate["symbol"]
            if sym in signal_map and sym not in watchlist_set and sym not in {c["symbol"] for c in self._screener_candidates}:
                d = signal_map[sym].to_dict()
                d["screener_reason"] = candidate["reason"]
                d["screener_category"] = candidate["category"]
                signals.append(d)

        # Refresh price cache from freshly computed signals so _update_dashboard
        # can display current prices without making blocking network calls.
        for _s in signals:
            if _p := _s.get("price"):
                self._price_cache[_s["symbol"]] = float(_p)

        # First-signal ntfy for high-conviction watch symbols (new listings, IPO pipeline)
        # Skip during the warmup tick so restarts don't spam notifications.
        for _sig_d in signals:
            _sym = _sig_d.get("symbol", "")
            if (_sym in _PRIORITY_WATCH_SYMBOLS
                    and _sym not in self._first_signal_sent
                    and _sig_d.get("composite") == "bullish"):
                self._first_signal_sent.add(_sym)
                if not self._warmup_done:
                    logger.info("First BULLISH signal for %s suppressed (warmup tick)", _sym)
                    continue
                _price = _sig_d.get("price", 0)
                _conf  = _sig_d.get("confidence", 0)
                logger.info("First BULLISH signal for priority watch symbol %s @ $%.2f", _sym, _price)
                self._notifier.send(
                    f"[PRIORITY] First BULLISH signal: {_sym}",
                    f"{_sym} — first bullish composite signal detected!\n"
                    f"Price: ${_price:.2f} | Confidence: {_conf:.0%}\n"
                    f"RSI={_sig_d.get('rsi', 'N/A')}, MACD_hist={_sig_d.get('macd_hist', 'N/A')}\n"
                    f"New listing — limited history, confirm before sizing up.",
                )

        if not is_market_hours():
            self._latest_signals = signals
            self._update_dashboard(trading=False)
            return

        # Snapshot positions across ALL accounts before the loop so each account
        # can avoid buying symbols another account already holds.
        all_acct_positions: dict[str, set[str]] = {}
        for _a in self._accounts:
            try:
                all_acct_positions[_a.label] = set(_a.broker.get_open_positions().keys())
            except Exception:
                all_acct_positions[_a.label] = set()

        # Collect AI decisions across all accounts; keep highest-confidence per symbol
        mcp_set = set(mcp_syms)
        # Promote top N screener picks to tradeable if scanner is enabled
        scanner_set: set[str] = set()
        if self._cfg.scanner_daily_picks > 0 and self._screener_candidates:
            _picks = [c["symbol"] for c in self._screener_candidates
                      if c["symbol"] not in watchlist_set and c["symbol"] not in mcp_set]
            scanner_set = set(_picks[:self._cfg.scanner_daily_picks])
            if scanner_set:
                logger.info("Scanner promoting %d picks to tradeable: %s", len(scanner_set), sorted(scanner_set))
        tradeable_signal_map = {sym: sig for sym, sig in signal_map.items()
                                if sym in watchlist_set or sym in mcp_set or sym in scanner_set}
        ai_decisions: dict[str, TradeDecision] = {}
        for acct in self._accounts:
            try:
                # Symbols held by any OTHER account — agentic won't mirror default and vice versa
                other_held = set().union(*(pos for lbl, pos in all_acct_positions.items() if lbl != acct.label))
                acct_decisions = self._tick_account(acct, tradeable_signal_map, other_held)
                for sym, dec in acct_decisions.items():
                    if sym not in ai_decisions or dec.confidence > ai_decisions[sym].confidence:
                        ai_decisions[sym] = dec
            except Exception as exc:
                logger.error("[%s] Account tick error: %s", acct.label, exc)

        # Enrich signals with best AI decision so dashboard + auto-trigger can use them
        enriched = []
        for sig_dict in signals:
            sym = sig_dict.get("symbol", "")
            dec = ai_decisions.get(sym)
            if dec:
                sig_dict = {**sig_dict,
                    "ai_action":     dec.action,
                    "ai_confidence": round(dec.confidence, 3),
                    "ai_consensus":  dec.consensus,
                    "ai_models":     dec.models_used,
                }
            enriched.append(sig_dict)
        self._latest_signals = enriched
        self._last_signal_map = signal_map

        self._update_dashboard(trading=True)

    def _should_decide(self, sig: SignalResult, key: tuple[str, str, bool]) -> bool:
        """Signal debouncing: skip AI decision if technicals haven't shifted significantly."""
        last = self._last_evaluated_signals.get(key)
        if last is None:
            return True

        # Criteria for skipping (must meet ALL to skip):
        # 1. Composite signal (bullish/bearish/neutral) is identical
        # 2. RSI is within 2 points
        # 3. MACD histogram sign hasn't flipped
        # 4. Confidence hasn't changed by more than 5% absolute

        same_composite = sig.composite == last.composite
        rsi_stable     = abs((sig.rsi or 0) - (last.rsi or 0)) <= 2.0
        
        hist_now = sig.macd_hist or 0
        hist_last = last.macd_hist or 0
        macd_stable = (hist_now >= 0) == (hist_last >= 0)

        conf_stable = abs(sig.confidence - last.confidence) <= 0.05

        return not (same_composite and rsi_stable and macd_stable and conf_stable)

    def _tick_account(self, acct: AccountContext, signal_map: dict[str, SignalResult], other_held: set[str] | None = None) -> dict[str, TradeDecision]:
        decisions: dict[str, TradeDecision] = {}
        if acct.risk.kill_switch_active:
            return decisions

        try:
            equity = acct.broker.get_portfolio_equity()
        except Exception as exc:
            logger.error("[%s] Could not fetch equity: %s", acct.label, exc)
            return decisions

        # Crypto is not account-scoped in Robinhood — a crypto buy drains cash
        # from whichever account Robinhood selects, not necessarily accounts[0].
        # Apply the same crypto equity to every live account's combined check so
        # that a cash→crypto transfer is always neutral regardless of which
        # account's cash was used.
        crypto_usd = 0.0
        if not acct.broker.paper:
            try:
                _ce = acct.broker.get_crypto_equity()
                self._crypto_equity_cache = _ce
                crypto_usd = _ce.get("total_usd", 0.0)
            except Exception:
                crypto_usd = self._crypto_equity_cache.get("total_usd", 0.0)

        if acct.risk.check_drawdown(equity, crypto_usd):
            self._persist_kill_switch(acct)
            self._notifier.send(
                f"[{acct.label.upper()}] KILL SWITCH",
                f"Daily drawdown limit hit. Equity: ${equity:,.2f}",
            )
            return decisions

        open_positions = acct.broker.get_open_positions()
        # Cache so _update_dashboard can reuse without extra API calls
        self._account_cache[acct.label] = {"equity": equity, "positions": open_positions}

        try:
            from argus.metrics import (
                active_positions_count,
                daily_pnl_dollars,
                portfolio_equity_dollars,
            )
            portfolio_equity_dollars.labels(account=acct.label).set(equity)
            _start_eq = acct.db_starting_equity or acct.risk.session_entry_equity
            daily_pnl_dollars.labels(account=acct.label).set(equity - _start_eq)
            active_positions_count.labels(account=acct.label).set(len(open_positions))
        except Exception:  # pragma: no cover — metrics must never interrupt the trading loop
            pass

        # Stop-loss sweep — only positions argus opened (has an open flashcard)
        for sym, pos in list(open_positions.items()):
            try:
                card = self._flashcards.get_open_card_for_symbol(sym, acct.label)
                if not card:
                    continue  # pre-existing / recurring investment — don't touch
                current_price = acct.broker.get_price(sym)

                # ATR trailing stop: find highest close since entry and current ATR
                atr: float | None = None
                highest_since_entry: float | None = None
                sig = signal_map.get(sym)
                if sig:
                    atr = sig.atr
                if card.timestamp and atr:
                    try:
                        entry_dt = datetime.datetime.fromisoformat(card.timestamp).date()
                        from argus.storage.models import get_cached_historicals
                        with get_session() as _hs:
                            bars = get_cached_historicals(_hs, sym)
                        closes = [
                            float(b["close_price"])
                            for b in bars
                            if b.get("begins_at", "") >= str(entry_dt)
                        ]
                        if closes:
                            highest_since_entry = max(closes)
                    except Exception:
                        pass

                if acct.risk.should_stop_loss(
                    sym, pos["avg_price"], current_price, pos.get("qty", 0),
                    atr=atr, highest_since_entry=highest_since_entry,
                ):
                    self._execute_sell(acct, sym, pos["qty"], reason="stop-loss")
                    open_positions.pop(sym, None)
            except Exception as exc:
                logger.error("[%s] Stop-loss check failed for %s: %s", acct.label, sym, exc)

        daily_pnl_pct = self._daily_pnl_pct(acct, equity)

        # Load sell-time constraints once for the entire tick (avoid per-symbol DB round-trips)
        try:
            with get_session() as session:
                from argus.storage.models import get_exit_only_symbols
                _exit_only = get_exit_only_symbols(session)
                _sell_by   = get_sell_by_dates(session)
                _db_day_trades = count_day_trades_last_5_days(session, acct.label)
        except Exception as exc:
            logger.error("[%s] Could not load sell constraints: %s", acct.label, exc)
            _exit_only, _sell_by, _db_day_trades = set(), {}, 0

        for symbol, sig in signal_map.items():
            try:
                if not acct.crypto_enabled and symbol in CRYPTO_SYMBOLS:
                    continue

                # DEBOUNCING CHECK
                _cache_key = (acct.label, symbol, symbol in open_positions)
                if not self._should_decide(sig, _cache_key) and _cache_key in self._last_decisions:
                    decision = self._last_decisions[_cache_key]
                    logger.debug("[%s][%s] Signal stable; reusing last AI decision", acct.label, symbol)
                else:
                    decision = self._decision.decide(
                        signal=sig,
                        portfolio_equity=equity,
                        open_positions=open_positions,
                        daily_pnl_pct=daily_pnl_pct,
                        max_positions=self._cfg.max_positions,
                        fundamentals_block=self._fundamentals.to_prompt_block(symbol),
                    )
                    # Don't cache flawed decisions — a model error (e.g. billing
                    # outage) would otherwise be replayed until the signal shifts
                    if decision.is_error or decision.partial_error:
                        self._last_evaluated_signals.pop(_cache_key, None)
                        self._last_decisions.pop(_cache_key, None)
                    else:
                        self._last_evaluated_signals[_cache_key] = sig
                        self._last_decisions[_cache_key] = decision

                    try:
                        from argus.metrics import decisions_total
                        decisions_total.labels(decision=decision.action, account=acct.label).inc()
                    except Exception:  # pragma: no cover — metrics must never interrupt the trading loop
                        pass

                if decision.is_error:
                    logger.critical(
                        "[%s][%s] AI decision engine failed — both models errored, holding",
                        acct.label, symbol,
                    )
                    self._notifier.send(
                        f"[{acct.label.upper()}] AI ERROR — {symbol}",
                        f"Both models failed to decide on {symbol}. Holding. Reason: {decision.reasoning[:200]}",
                    )

                logger.info(
                    "[%s][%s] %s → %s (conf %.0f%% risk=%s) | %s",
                    acct.label, symbol,
                    sig.composite.upper(),
                    decision.action,
                    decision.confidence * 100,
                    decision.risk_level,
                    decision.reasoning[:80],
                )

                # ── Deadline exit override ───────────────────────────────────
                sbd_str = _sell_by.get(symbol)
                if sbd_str:
                    sbd = datetime.date.fromisoformat(sbd_str)
                    days_left = (sbd - datetime.date.today()).days
                    if symbol in open_positions and days_left <= _SELL_BY_FORCE_DAYS:
                        logger.warning(
                            "[%s][%s] DEADLINE EXIT — forcing SELL with %d days until %s",
                            acct.label, symbol, days_left, sbd_str,
                        )
                        self._execute_sell(
                            acct, symbol, open_positions[symbol]["qty"],
                            reason=f"Deadline exit — sell by {sbd_str} ({days_left}d remaining)",
                        )
                        open_positions.pop(symbol, None)
                        decisions[symbol] = decision
                        continue
                    if decision.action == "BUY":
                        logger.info(
                            "[%s][%s] BUY blocked — sell_by_date %s (%d days)",
                            acct.label, symbol, sbd_str, days_left,
                        )
                        continue

                if decision.action == "BUY":
                    if symbol in _exit_only:
                        logger.info("[%s][%s] BUY skipped — exit-only symbol", acct.label, symbol)
                        continue
                    # Sell cooldown: block rebuy for 4 hours after a voluntary sell
                    _sold_at = acct.sell_cooldown.get(symbol)
                    if _sold_at is not None:
                        _hours_since = (datetime.datetime.now(_UTC) - _sold_at).total_seconds() / 3600
                        if _hours_since < 4.0:
                            logger.info(
                                "[%s][%s] BUY blocked — sold %.1fh ago (cooldown 4h)",
                                acct.label, symbol, _hours_since,
                            )
                            continue
                        else:
                            acct.sell_cooldown.pop(symbol, None)
                    # Stop-loss cooldown: block re-entry for N days after a stop-loss exit
                    _stopped_at = acct.stop_loss_cooldown.get(symbol)
                    if _stopped_at is not None:
                        _days_since = (datetime.datetime.now(_UTC) - _stopped_at).total_seconds() / 86400
                        if _days_since < _STOP_LOSS_REENTRY_DAYS:
                            logger.info(
                                "[%s][%s] BUY blocked — stop-loss fired %.1fd ago (cooldown %dd)",
                                acct.label, symbol, _days_since, _STOP_LOSS_REENTRY_DAYS,
                            )
                            continue
                        else:
                            acct.stop_loss_cooldown.pop(symbol, None)
                    if not acct.allow_overlap and other_held and symbol in other_held:
                        logger.info("[%s][%s] BUY skipped — already held by another account", acct.label, symbol)
                        continue
                    if decision.confidence < acct.min_confidence:
                        logger.info(
                            "[%s][%s] BUY blocked — confidence %.0f%% below minimum %.0f%%",
                            acct.label, symbol, decision.confidence * 100, self._cfg.min_confidence * 100,
                        )
                        continue
                    # RSI gate: skip neutral-zone entries (RSI 45-55 has 29% WR vs 53% at 55-70)
                    if sig.rsi is not None and sig.rsi < acct.rsi_floor:
                        logger.info(
                            "[%s][%s] BUY blocked — RSI %.1f below momentum threshold (%.0f)",
                            acct.label, symbol, sig.rsi, acct.rsi_floor,
                        )
                        continue
                    # Earnings guard: block BUY within 5 days of earnings report
                    _earn_blocked, _earn_reason = self._earnings_guard.should_block_buy(symbol)
                    if _earn_blocked:
                        logger.info("[%s][%s] BUY blocked — %s", acct.label, symbol, _earn_reason)
                        continue
                    # Price book guard: skip BUY when bid/ask spread is too wide
                    _book_blocked, _book_reason = self._price_book.should_block_buy(symbol)
                    if _book_blocked:
                        logger.info("[%s][%s] BUY blocked — %s", acct.label, symbol, _book_reason)
                        continue
                    # Subtract cash reserve so Argus never deploys reserved funds.
                    deployable = max(0.0, equity - acct.cash_reserve)
                    if acct.cash_reserve > 0 and deployable < equity:
                        logger.debug("[%s] Cash reserve $%.0f active — deployable equity $%.0f",
                                     acct.label, acct.cash_reserve, deployable)
                    risk_check = acct.risk.approve_buy(symbol, deployable, open_positions, _db_day_trades)
                    if not risk_check.allowed:
                        logger.info("[%s][%s] BUY blocked: %s", acct.label, symbol, risk_check.reason)
                        continue
                    # Cap at actual buying power — equity includes unsettled/position value
                    buying_power = acct.broker.get_buying_power()
                    buy_amount = min(risk_check.dollar_amount, max_buy_amount(buying_power))
                    if buy_amount < risk_check.dollar_amount:
                        logger.debug("[%s][%s] Position sized down to $%.0f (buying power $%.0f)",
                                     acct.label, symbol, buy_amount, buying_power)
                    if buy_amount < 25.0:
                        logger.info("[%s][%s] BUY blocked — insufficient buying power ($%.2f)",
                                    acct.label, symbol, buying_power)
                        continue
                    self._route_buy(acct, symbol, buy_amount, decision, sig, signal_obj=sig)
                    open_positions = acct.broker.get_open_positions()

                elif decision.action == "SELL" and symbol not in open_positions:
                    logger.debug("[%s][%s] SELL ignored — not held in this account", acct.label, symbol)

                elif decision.action == "SELL":
                    # Never sell positions argus didn't open (pre-existing / recurring investments)
                    card = self._flashcards.get_open_card_for_symbol(symbol, acct.label)
                    if not card:
                        logger.info("[%s][%s] SELL blocked — not an argus-opened position", acct.label, symbol)
                        decisions[symbol] = decision
                        continue
                    # Minimum hold: don't let AI sell before min_hold_hours (stop-loss still fires)
                    if acct.min_hold_hours > 0 and card.timestamp:
                        try:
                            entry_dt = datetime.datetime.fromisoformat(card.timestamp)
                            hold_hours = (datetime.datetime.now(_UTC) - entry_dt).total_seconds() / 3600
                            if hold_hours < acct.min_hold_hours:
                                logger.info(
                                    "[%s][%s] SELL blocked — held %.1fh, minimum %.0fh (stop-loss still active)",
                                    acct.label, symbol, hold_hours, acct.min_hold_hours,
                                )
                                decisions[symbol] = decision
                                continue
                        except Exception:
                            pass
                    # Tax lot gate: defer voluntary sells when lot is nearly long-term
                    _tax_defer, _tax_reason = self._tax_lots.should_defer_sell(symbol)
                    if _tax_defer:
                        logger.info("[%s][%s] SELL deferred — %s", acct.label, symbol, _tax_reason)
                        decisions[symbol] = decision
                        continue
                    self._execute_sell(acct, symbol, open_positions[symbol]["qty"], reason=decision.reasoning)
                    open_positions.pop(symbol, None)

                decisions[symbol] = decision

            except Exception as exc:
                logger.error("[%s] Error processing %s: %s", acct.label, symbol, exc)

        self._update_positions_in_db(open_positions, acct)
        return decisions

    def _route_buy(
        self,
        acct: AccountContext,
        symbol: str,
        dollar_amount: float,
        decision: TradeDecision,
        sig: SignalResult,
        signal_obj: SignalResult | None = None,
    ) -> None:
        self._execute_buy(acct, symbol, dollar_amount, decision.reasoning, signal=signal_obj, decision=decision)

    _APPROVAL_TTL_SECONDS = 1800  # 30 minutes

    _APPROVAL_PRICE_DRIFT_PCT = 0.03   # cancel BUY if price rose >3% since queued

    def _poll_approvals(self) -> None:
        now = datetime.datetime.now(_UTC)
        for acct in self._accounts:
            for trade_id in list(acct.pending_approvals):
                info = acct.pending_approvals[trade_id]
                sym = info.get("symbol", "")

                # Auto-expire stale approvals (30 min TTL)
                queued_at_str = info.get("queued_at")
                if queued_at_str:
                    try:
                        queued_at = datetime.datetime.fromisoformat(queued_at_str)
                        if (now - queued_at).total_seconds() > self._APPROVAL_TTL_SECONDS:
                            acct.pending_approvals.pop(trade_id)
                            web_dashboard.clear_approval(trade_id)
                            logger.warning("[%s] Approval %s expired (>30 min): %s", acct.label, trade_id, sym)
                            continue
                    except Exception:
                        pass

                # Auto-expire if price has drifted too far from when trade was queued
                price_at_queue = info.get("price_at_queue")
                if price_at_queue and price_at_queue > 0 and sym in self._last_signal_map:
                    current_price = self._last_signal_map[sym].price
                    drift = (current_price - price_at_queue) / price_at_queue
                    action = info.get("action", "BUY")
                    # BUY: cancel if price rose too much (worse entry)
                    # SELL: cancel if price fell too much (worse exit)
                    if (action == "BUY" and drift > self._APPROVAL_PRICE_DRIFT_PCT) or \
                       (action == "SELL" and drift < -self._APPROVAL_PRICE_DRIFT_PCT):
                        acct.pending_approvals.pop(trade_id)
                        web_dashboard.clear_approval(trade_id)
                        logger.warning(
                            "[%s] Approval %s cancelled — price drifted %.1f%% (queued=%.2f now=%.2f): %s",
                            acct.label, trade_id, drift * 100, price_at_queue, current_price, sym,
                        )
                        self._notifier.send(
                            f"[{acct.label.upper()}] Approval cancelled: {action} {sym}",
                            f"Price moved {drift:+.1%} since queued (${price_at_queue:.2f} → ${current_price:.2f}). Re-run scan to get fresh signal.",
                        )
                        continue

                decision = web_dashboard.get_approval_decision(trade_id)
                if decision is None:
                    continue
                info = acct.pending_approvals.pop(trade_id)
                web_dashboard.clear_approval(trade_id)
                if decision == "approved":
                    logger.info("[%s] Executing approved trade %s: BUY %s", acct.label, trade_id, info["symbol"])
                    self._execute_buy(
                        acct, info["symbol"], info["dollar_amount"], info["reasoning"],
                        signal=info.get("_sig"), decision=info.get("_decision"),
                    )
                else:
                    logger.info("[%s] Trade %s denied by user", acct.label, trade_id)

    # ── Trade execution ──────────────────────────────────────────────────────

    def _execute_buy(
        self,
        acct: AccountContext,
        symbol: str,
        dollar_amount: float,
        reasoning: str,
        signal: SignalResult | None = None,
        decision: TradeDecision | None = None,
    ) -> None:
        # ── Step 1: broker order ─────────────────────────────────────────────
        try:
            result = acct.broker.buy(symbol, dollar_amount)
        except Exception as exc:
            logger.error("[%s] Buy broker call failed for %s: %s", acct.label, symbol, exc)
            return

        if not result.filled:
            logger.warning("[%s][%s] Buy order not filled", acct.label, symbol)
            return

        # ── Step 2: DB write (order confirmed filled) ────────────────────────
        trade_id = result.order_id
        stop_price = acct.risk.stop_loss_price(result.price)
        if result.paper:
            acct.broker.set_paper_stop_loss(symbol, stop_price)
        try:
            with get_session() as session:
                upsert_position(session, symbol, result.quantity, result.price, stop_price, acct.label)
                session.add(Trade(
                    symbol=symbol,
                    side="buy",
                    quantity=result.quantity,
                    price=result.price,
                    total_value=result.quantity * result.price,
                    paper=result.paper,
                    order_id=trade_id,
                    reasoning=reasoning[:4000],
                ))
                self._increment_trade_count(session)
        except Exception as exc:
            logger.critical(
                "[%s] BROKER BUY FILLED BUT DB WRITE FAILED for %s: %s — check brokerage positions!",
                acct.label, symbol, exc,
            )
            self._notifier.send(
                f"[{acct.label.upper()}] CRITICAL: Buy DB write failed — {symbol}",
                f"Broker order FILLED but local records were not saved. "
                f"Check your brokerage account for {symbol} position. Error: {str(exc)[:200]}",
            )
            return

        if signal is not None and decision is not None:
            self._flashcards.record_trade(
                trade_id=trade_id,
                symbol=symbol,
                action="BUY",
                account=acct.label,
                signal=signal,
                decision=decision,
                entry_price=result.price,
                dollar_amount=dollar_amount,
            )

        try:
            from argus.metrics import trades_total
            trades_total.labels(action="buy", account=acct.label).inc()
        except Exception:  # pragma: no cover — metrics must never interrupt the trading loop
            pass

        self._recent_trades.appendleft({
            "time": datetime.datetime.now(_UTC).strftime("%H:%M:%S"),
            "symbol": symbol,
            "side": "buy",
            "quantity": result.quantity,
            "price": result.price,
            "account": acct.label,
        })
        self._notifier.send(
            f"[{acct.label.upper()}] BUY {symbol}",
            f"Bought {result.quantity:.4f} {symbol} @ ${result.price:.4f} (${result.quantity * result.price:.2f})",
        )

    def _execute_sell(self, acct: AccountContext, symbol: str, quantity: float, reason: str = "") -> bool:
        """Returns True if the sell was successfully filled."""
        # ── Step 1: broker order ─────────────────────────────────────────────
        try:
            result = acct.broker.sell(symbol, quantity)
        except Exception as exc:
            logger.error("[%s] Execute sell broker call failed for %s: %s", acct.label, symbol, exc)
            return False

        if not result.filled:
            logger.warning("[%s][%s] Sell order not filled", acct.label, symbol)
            return False

        # Record sell time so the BUY cooldown can block an immediate rebuy
        _now = datetime.datetime.now(_UTC)
        acct.sell_cooldown[symbol] = _now
        outcome = "stop-loss" if "stop-loss" in reason.lower() else "sell"
        if outcome == "stop-loss":
            acct.stop_loss_cooldown[symbol] = _now

        # ── Step 2: flashcard close ──────────────────────────────────────────
        for card in self._flashcards.get_all():
            if card.symbol == symbol and card.account == acct.label and card.exit_price is None:
                self._flashcards.close_trade(card.trade_id, result.price, outcome)
                break

        # ── Step 3: DB write (broker already filled — critical if this fails) ─
        try:
            with get_session() as session:
                delete_position(session, symbol, acct.label)
                session.add(Trade(
                    symbol=symbol,
                    side="sell",
                    quantity=result.quantity,
                    price=result.price,
                    total_value=result.quantity * result.price,
                    paper=result.paper,
                    order_id=result.order_id,
                    reasoning=reason[:4000],
                ))
                self._increment_trade_count(session)
                # Detect day trade: same symbol bought today on this account
                if self._is_day_trade(acct, symbol):
                    acct.risk.record_day_trade()
                    increment_day_trades(session, acct.label)
        except Exception as exc:
            logger.critical(
                "[%s] BROKER SELL MAY HAVE FILLED BUT DB WRITE FAILED for %s: %s — check brokerage positions!",
                acct.label, symbol, exc,
            )
            self._notifier.send(
                f"[{acct.label.upper()}] CRITICAL: Sell DB write failed — {symbol}",
                f"Broker sell order may have filled but local records were not updated. "
                f"Check your brokerage account for {symbol} position. Error: {str(exc)[:200]}",
            )
            return True  # sell did fill at the broker; caller should treat as success

        # ── Step 4: in-memory + notification ────────────────────────────────
        try:
            from argus.metrics import trades_total
            trades_total.labels(action="sell", account=acct.label).inc()
        except Exception:  # pragma: no cover — metrics must never interrupt the trading loop
            pass

        self._recent_trades.appendleft({
            "time": datetime.datetime.now(_UTC).strftime("%H:%M:%S"),
            "symbol": symbol,
            "side": "sell",
            "quantity": result.quantity,
            "price": result.price,
            "account": acct.label,
        })
        self._notifier.send(
            f"[{acct.label.upper()}] SELL {symbol}",
            f"Sold {result.quantity:.4f} {symbol} @ ${result.price:.4f} | {reason[:100]}",
        )
        return True

    def _is_day_trade(self, acct: AccountContext, symbol: str) -> bool:
        """True if this account bought symbol today — making the same-day sell a day trade."""
        today_start = datetime.datetime.combine(datetime.date.today(), datetime.time.min, tzinfo=_UTC)
        try:
            with get_session() as session:
                count = (
                    session.query(Trade)
                    .filter(
                        Trade.symbol == symbol,
                        Trade.side == "buy",
                        Trade.paper == acct.broker.paper,
                        Trade.created_at >= today_start,
                    )
                    .count()
                )
                return count > 0
        except Exception:
            return False

    # ── Force-close (web dashboard) ──────────────────────────────────────────

    def _check_force_close(self) -> None:
        symbol = web_dashboard.get_force_close_symbol()
        if not symbol:
            return
        for acct in self._accounts:
            positions = self._account_cache.get(acct.label, {}).get("positions", {})
            if symbol in positions:
                self._execute_sell(acct, symbol, positions[symbol]["qty"], reason="force-close via dashboard")

    def _check_promotions(self) -> None:
        """Sell from Default account and re-buy on Agentic (promote position)."""
        req = web_dashboard.get_promote_request()
        if not req:
            return
        symbol     = req["symbol"]
        from_label = req.get("from_account", "default")
        to_label   = req.get("to_account",   "agentic")

        # Validate known account labels
        valid_labels = {a.label for a in self._accounts}
        if from_label not in valid_labels or to_label not in valid_labels:
            logger.warning("Promote: invalid account labels %s → %s", from_label, to_label)
            return

        from_acct = next((a for a in self._accounts if a.label == from_label), None)
        to_acct   = next((a for a in self._accounts if a.label == to_label),   None)
        if not from_acct or not to_acct:
            return

        positions = self._account_cache.get(from_acct.label, {}).get("positions", {})
        if symbol not in positions:
            logger.warning("Promote: %s not found in %s positions", symbol, from_label)
            return

        pos   = positions[symbol]
        price = self._price_cache.get(symbol, 0.0)
        if not price:
            logger.warning("Promote: no cached price for %s — skipping (will retry next tick)", symbol)
            return
        qty          = pos["qty"]
        dollar_value = qty * price

        logger.info("Promoting %s from %s → %s ($%.2f)", symbol, from_label, to_label, dollar_value)

        # Step 1: sell on source account
        sell_ok = self._execute_sell(from_acct, symbol, qty, reason=f"promote to {to_label}")
        if not sell_ok:
            logger.error("Promote: sell of %s on %s failed — aborting re-buy", symbol, from_label)
            return

        # Step 2: run risk checks on the target account before buying
        try:
            to_equity    = to_acct.broker.get_portfolio_equity()
            to_positions = to_acct.broker.get_open_positions()
        except Exception as exc:
            logger.critical(
                "PROMOTE INCOMPLETE: sold %s on %s but cannot reach %s to re-buy — check positions! (%s)",
                symbol, from_label, to_label, exc,
            )
            self._notifier.send(
                "[PROMOTE] Incomplete — action required",
                f"Sold {symbol} on {from_label} but could not fetch {to_label} state. Re-buy manually.",
            )
            return

        with get_session() as session:
            db_day_trades = count_day_trades_last_5_days(session, to_acct.label)
        risk_check = to_acct.risk.approve_buy(symbol, to_equity, to_positions, db_day_trades)
        if not risk_check.allowed:
            logger.critical(
                "PROMOTE INCOMPLETE: sold %s on %s but re-buy on %s blocked — %s",
                symbol, from_label, to_label, risk_check.reason,
            )
            self._notifier.send(
                "[PROMOTE] Re-buy blocked — action required",
                f"Sold {symbol} on {from_label}. Re-buy on {to_label} blocked: {risk_check.reason}. Re-buy manually.",
            )
            return

        # Step 3: re-buy on target account — cap at what risk check approved
        capped_amount = min(dollar_value, risk_check.dollar_amount)
        self._execute_buy(to_acct, symbol, capped_amount, f"promoted from {from_label}")

    # ── Robinhood MCP helpers ────────────────────────────────────────────────

    def _fetch_realized_pnl(self) -> None:
        """Pull official realized P&L from Robinhood MCP for each account.

        Maps account number → account label so we can key by label in the state.
        Uses span=3month which covers all trades since Argus inception (Aug 2026).
        Silently no-ops if the keychain token is unavailable or the call fails.
        """
        from argus.broker.robinhood_mcp import (  # lazy import
            get_realized_pnl as _rh_pnl,
        )

        for acct in self._accounts:
            acct_num = acct.account_number
            if not acct_num:
                continue
            try:
                data = _rh_pnl(acct_num, span="3month")
                self._realized_pnl[acct.label] = data
                logger.debug(
                    "[%s] realized P&L refreshed: %.2f (%.1f%%)",
                    acct.label, data["total_returns"], data["total_rate"] * 100,
                )
            except Exception as exc:
                logger.debug("[%s] realized P&L fetch failed: %s", acct.label, exc)

    # ── Dashboard state ──────────────────────────────────────────────────────

    def _update_dashboard(self, trading: bool = True) -> None:
        total_equity = 0.0
        total_entry_equity = 0.0
        pos_display: dict = {}
        kill_switch = False

        for acct in self._accounts:
            try:
                cached = self._account_cache.get(acct.label, {})
                eq = cached.get("equity", 0.0)
                positions_raw = cached.get("positions") or {}
                total_equity += eq
                total_entry_equity += acct.risk.session_entry_equity
                kill_switch = kill_switch or acct.risk.kill_switch_active

                for sym, pos in positions_raw.items():
                    try:
                        cur = self._price_cache.get(sym, pos["avg_price"])
                        pnl_pct = (cur - pos["avg_price"]) / pos["avg_price"] * 100 if pos["avg_price"] else 0
                        key = f"{sym} [{acct.label}]"
                        pos_display[key] = {
                            "quantity": pos["qty"],
                            "entry_price": pos["avg_price"],
                            "current_price": cur,
                            "stop_loss_price": acct.risk.stop_loss_price(pos["avg_price"]),
                            "unrealized_pnl": (cur - pos["avg_price"]) * pos["qty"],
                            "unrealized_pnl_pct": pnl_pct,
                            "account": acct.label,
                        }
                    except Exception:
                        pass
            except Exception:
                pass

        daily_pnl = total_equity - total_entry_equity
        daily_pnl_pct = (daily_pnl / total_entry_equity * 100) if total_entry_equity else 0.0

        day_trades = sum(a.risk.day_trade_count for a in self._accounts)

        # Refresh official realized P&L once on startup then every ~2h
        if self._realized_pnl_tick == 0:
            self._fetch_realized_pnl()
        self._realized_pnl_tick = (self._realized_pnl_tick + 1) % 120

        accounts_state = {}
        for acct in self._accounts:
            cached = self._account_cache.get(acct.label, {})
            eq = cached.get("equity", 0.0)
            # Use DB starting equity for display so "Today P&L" reflects the
            # start-of-day baseline rather than the risk manager's combined baseline.
            entry_eq = acct.db_starting_equity or acct.risk.session_entry_equity
            acct_pnl = eq - entry_eq
            acct_pnl_pct = (acct_pnl / entry_eq * 100) if entry_eq else 0.0

            try:
                with get_session() as _sess:
                    reset_baseline = get_reset_baseline(_sess, acct.label)
            except Exception:
                reset_baseline = entry_eq
            since_reset_pnl = eq - reset_baseline if reset_baseline else 0.0
            since_reset_pnl_pct = (since_reset_pnl / reset_baseline * 100) if reset_baseline else 0.0

            acct_positions = {}
            positions_raw = cached.get("positions") or {}
            for sym, pos in positions_raw.items():
                try:
                    cur = self._price_cache.get(sym, pos["avg_price"])
                    pnl_pct = (cur - pos["avg_price"]) / pos["avg_price"] * 100 if pos["avg_price"] else 0
                    acct_positions[sym] = {
                        "quantity": pos["qty"],
                        "entry_price": pos["avg_price"],
                        "current_price": cur,
                        "stop_loss_price": acct.risk.stop_loss_price(pos["avg_price"]),
                        "unrealized_pnl_pct": pnl_pct,
                    }
                except Exception:
                    pass
            rh_pnl = self._realized_pnl.get(acct.label, {})
            accounts_state[acct.label] = {
                "equity": eq,
                "daily_pnl": acct_pnl,
                "daily_pnl_pct": acct_pnl_pct,
                "since_reset_pnl": since_reset_pnl,
                "since_reset_pnl_pct": since_reset_pnl_pct,
                "reset_baseline": reset_baseline,
                "realized_pnl": rh_pnl.get("total_returns"),
                "realized_pnl_rate": rh_pnl.get("total_rate"),
                "kill_switch": acct.risk.kill_switch_active,
                "day_trades": acct.risk.day_trade_count,
                "auto_trade": acct.auto_trade,
                "positions": acct_positions,
                "trades": [t for t in list(self._recent_trades) if t.get("account") == acct.label][:10],
                "pending_approvals": len(acct.pending_approvals),
                "equity_goal": self._cfg.equity_goal,
            }

        # Use tick-cached crypto equity — the tick thread already called get_crypto_equity()
        # under the 90s timeout guard; calling it live here would hang the main loop.
        crypto_equity = self._crypto_equity_cache

        from argus.dashboard.token_tracker import get_summary as _token_summary
        tokens = _token_summary()
        lifetime_cost = tokens.get("lifetime_cost_usd", 0.0)
        
        perf = self._flashcards.performance()
        scorecard = self._flashcards.readiness_scorecard(lifetime_cost=lifetime_cost)
        
        # Periodic AI Vote (every 200 ticks or if we just became statistically ready)
        if (self._ticks_since_vote >= 200) or (scorecard["is_ready"] and not self._last_ai_vote.get("agreed")):
            self._last_ai_vote = self._decision.go_live_vote(perf)
            self._ticks_since_vote = 0
        else:
            self._ticks_since_vote += 1

        recent_cards = self._flashcards.get_recent(20)
        state = {
            "paper_trade": self._cfg.paper_trade,
            "kill_switch": kill_switch,
            "paused": web_dashboard.is_paused(),
            "equity": total_equity,
            "daily_pnl": daily_pnl,
            "daily_pnl_pct": daily_pnl_pct,
            "trade_count": self._today_trade_count(),
            "day_trades": day_trades,
            "positions": pos_display,
            "signals": self._latest_signals,
            "recent_trades": list(self._recent_trades)[:20],
            "accounts": accounts_state,
            "flashcards": [c.as_dict() for c in recent_cards],
            "flashcard_summary": self._flashcards.summary(),
            "market_session":    self._market_session,
            "scan_interval":     self._current_interval,
            "interval_override": self._scan_interval_override,
            "next_scan_at":      self._next_scan_at.isoformat() if self._next_scan_at else None,
            "token_usage":       tokens,
            "equity_goal":       self._cfg.equity_goal,
            "monthly_api_budget":    self._cfg.monthly_api_budget,
            "large_trade_threshold": self._cfg.large_trade_threshold,
            "performance":       perf,
            "readiness_scorecard": scorecard,
            "ai_vote":           self._last_ai_vote,
            "ai_status":         _get_ai_status(),
            "ai_models":         _get_model_info(),
            "crypto_equity":     crypto_equity,
            "watchlist":         web_dashboard.get_watchlist(),
            "screener":          self._screener_candidates,
        }
        self._terminal.update(state)
        web_dashboard.push_state(state)
        self._warmup_done = True

    # ── Storage helpers ──────────────────────────────────────────────────────

    def _restore_session_state(self) -> None:
        """Load per-account starting equity, kill switch, day trade count, and stop-loss cooldowns from DB."""
        today = datetime.date.today()
        restored_ks: list[str] = []
        with get_session() as session:
            for acct in self._accounts:
                row = get_or_create_account_daily_stats(
                    session, today, acct.label, acct.risk.session_entry_equity
                )
                if row.starting_equity > 0:
                    # Store for dashboard display only — do NOT feed into the risk
                    # manager. Restoring only the stock portion from a stale DB
                    # snapshot while crypto_session_equity reflects the current live
                    # value creates a time-mismatch that produces a falsely inflated
                    # combined_baseline and spurious kill-switch triggers every time
                    # Argus restarts after crypto has been bought.
                    acct.db_starting_equity = row.starting_equity
                # Explicitly sync kill switch with today's DB state so a stale
                # in-memory True from the previous day is cleared on day rollover.
                if row.kill_switch_triggered:
                    acct.risk._kill_switch = True
                    restored_ks.append(acct.label)
                else:
                    acct.risk._kill_switch = False
                # Seed today's per-account day trade count from DB so restarts don't
                # under-count and mistakenly allow buys that would breach PDT.
                today_dt = get_today_day_trades(session, acct.label)
                acct.risk._day_trade_count = max(acct.risk._day_trade_count, today_dt)

                # Restore stop-loss cooldown from recent sell trades so a restart
                # doesn't wipe the N-day re-entry block on stopped-out symbols.
                cutoff = datetime.datetime.now(_UTC) - datetime.timedelta(days=_STOP_LOSS_REENTRY_DAYS)
                stop_sells = (
                    session.query(Trade)
                    .filter(
                        Trade.side == "sell",
                        Trade.reasoning == "stop-loss",
                        Trade.paper == acct.broker.paper,
                        Trade.created_at >= cutoff,
                    )
                    .all()
                )
                restored_sl: list[str] = []
                for t in stop_sells:
                    if t.symbol not in acct.stop_loss_cooldown:
                        acct.stop_loss_cooldown[t.symbol] = t.created_at
                        restored_sl.append(t.symbol)
                if restored_sl:
                    logger.info(
                        "[%s] Restored stop-loss cooldown for: %s",
                        acct.label, ", ".join(restored_sl),
                    )
        if restored_ks:
            logger.warning(
                "Kill switch restored for [%s] — drawdown limit was exceeded earlier today",
                ", ".join(restored_ks),
            )

    def _persist_kill_switch(self, acct: AccountContext) -> None:
        try:
            with get_session() as session:
                mark_account_kill_switch(session, datetime.date.today(), acct.label)
        except Exception as exc:
            logger.warning("Could not persist kill switch for [%s]: %s", acct.label, exc)

    def _handle_day_rollover(self, new_day: datetime.date) -> None:
        logger.info("Day rollover — resetting session state for %s", new_day)
        for acct in self._accounts:
            acct.risk.reset_day_trade_count()
            try:
                equity = acct.broker.get_portfolio_equity()
                acct.risk.set_session_equity(equity)
                acct.db_starting_equity = equity
            except Exception as exc:
                logger.error("[%s] Could not fetch equity for day rollover: %s", acct.label, exc)
        # Reset crypto baseline on every live account for the new day
        _first_live = next((a for a in self._accounts if not a.broker.paper), None)
        if _first_live:
            try:
                _crypto_start = _first_live.broker.get_crypto_equity().get("total_usd", 0.0)
                for _a in self._accounts:
                    if not _a.broker.paper:
                        _a.risk.set_crypto_session_equity(_crypto_start)
                logger.info("Crypto session baseline reset: $%.2f", _crypto_start)
            except Exception as exc:
                logger.warning("Could not reset crypto session baseline: %s", exc)
        # Init daily stats for new day using first account's equity as reference
        first_equity = self._accounts[0].risk.session_entry_equity if self._accounts else 0.0
        self._init_daily_stats(first_equity)
        self._restore_session_state()

    def _init_daily_stats(self, equity: float) -> None:
        today = datetime.date.today()
        with get_session() as session:
            get_or_create_daily_stats(session, today, equity)

    def _increment_trade_count(self, session) -> None:
        today = datetime.date.today()
        stats = session.query(DailyStats).filter_by(date=today).first()
        if stats:
            stats.trade_count = (stats.trade_count or 0) + 1

    def _today_trade_count(self) -> int:
        try:
            with get_session() as session:
                today = datetime.date.today()
                stats = session.query(DailyStats).filter_by(date=today).first()
                return stats.trade_count if stats else 0
        except Exception:
            return 0

    def _daily_pnl_pct(self, acct: AccountContext, equity: float) -> float:
        if acct.risk.session_entry_equity <= 0:
            return 0.0
        return (equity - acct.risk.session_entry_equity) / acct.risk.session_entry_equity * 100

    def _persist_signal(self, sig: SignalResult) -> None:
        try:
            with get_session() as session:
                session.add(Signal(
                    symbol=sig.symbol,
                    rsi=sig.rsi,
                    macd=sig.macd,
                    macd_signal=sig.macd_signal,
                    macd_hist=sig.macd_hist,
                    bb_upper=sig.bb_upper,
                    bb_mid=sig.bb_mid,
                    bb_lower=sig.bb_lower,
                    sma_20=sig.sma_20,
                    ema_50=sig.ema_50,
                    price=sig.price,
                    volume=sig.volume,
                    composite_signal=sig.composite,
                ))
        except Exception as exc:
            logger.debug("Signal persist failed: %s", exc)

    def _update_positions_in_db(self, positions: dict, acct: AccountContext | None = None) -> None:
        risk = acct.risk if acct else self._accounts[0].risk
        label = acct.label if acct else "main"
        with get_session() as session:
            for sym, pos in positions.items():
                upsert_position(
                    session, sym, pos["qty"], pos["avg_price"],
                    risk.stop_loss_price(pos["avg_price"]),
                    label,
                )
