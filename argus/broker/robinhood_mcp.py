"""Lightweight client for the Robinhood MCP HTTP server.

Borrows the OAuth token that Claude Code stores in the macOS keychain for its
`robinhood-trading` connector and calls the MCP JSON-RPC endpoint directly.

Argus never renews this token itself. Robinhood does not document refresh or
refresh-token rotation for external clients, and renewing here would likely
invalidate Claude Code's stored copy. When the token expires, calls fail fast
(no HTTP), one warning is logged, and Autopilot sends an alert asking the user
to reconnect the Robinhood connector in Claude Code. The keychain is re-read
periodically, so a reconnected token is picked up without restarting Argus.
"""

from __future__ import annotations

import json
import logging
import subprocess
import threading
import time
from typing import Any

import requests

logger = logging.getLogger(__name__)

_MCP_URL = "https://agent.robinhood.com/mcp/trading"
_KEYCHAIN_SERVICE = "Claude Code-credentials"
_RELOAD_INTERVAL_S = 10 * 60      # how often to re-check the keychain while unusable
_EXPIRY_MARGIN_MS = 2 * 60 * 1000  # treat a token this close to expiry as expired

# Cached keychain entry: {"accessToken", "expiresAt" (ms), ...} or {} if none found.
_token_cache: dict[str, Any] = {}
_token_lock = threading.Lock()
_last_load: float = 0.0            # time.monotonic() of the last keychain read
_rejected_token: str | None = None # access token Robinhood answered 401 to
_warned_state: str = "ok"          # last state we logged a warning for


def _load_token_from_keychain() -> dict[str, Any]:
    """Read the Robinhood MCP OAuth token from the macOS keychain."""
    try:
        raw = subprocess.check_output(
            ["security", "find-generic-password", "-s", _KEYCHAIN_SERVICE, "-w"],
            stderr=subprocess.DEVNULL,
            timeout=5,
        ).decode().strip()
        data = json.loads(raw)
        oauth = data.get("mcpOAuth", {})
        for key, val in oauth.items():
            if "robinhood" in key.lower() and isinstance(val, dict):
                return val
    except Exception as exc:
        logger.debug("robinhood_mcp: could not read token from keychain: %s", exc)
    return {}


def _state_locked() -> str:
    """Classify the cached token. Caller holds _token_lock."""
    tok = _token_cache.get("accessToken")
    if not tok:
        return "missing"
    if tok == _rejected_token:
        return "rejected"
    exp = _token_cache.get("expiresAt") or 0
    if exp and exp - int(time.time() * 1000) < _EXPIRY_MARGIN_MS:
        return "expired"
    return "ok"


def _refresh_cache_locked(force: bool = False) -> str:
    """Re-read the keychain if needed and return the token state. Caller holds _token_lock."""
    global _token_cache, _last_load, _warned_state
    state = _state_locked()
    now = time.monotonic()
    if force or (state != "ok" and now - _last_load >= _RELOAD_INTERVAL_S) or not _last_load:
        _token_cache = _load_token_from_keychain()
        _last_load = now
        state = _state_locked()
    if state != _warned_state:
        if state == "ok":
            logger.info("robinhood_mcp: token is valid again — extra market data restored")
        else:
            logger.warning(
                "robinhood_mcp: token %s — extra market data (indicators, ratings, financials) "
                "unavailable. Reconnect the robinhood-trading connector in Claude Code.",
                state,
            )
        _warned_state = state
    return state


def _get_access_token() -> str | None:
    """Return the access token if it is usable, else None (no network calls)."""
    with _token_lock:
        if _refresh_cache_locked() != "ok":
            return None
        return _token_cache.get("accessToken")


def token_status() -> dict[str, Any]:
    """State of the borrowed token, for alerts: state is ok/expired/rejected/missing."""
    with _token_lock:
        state = _refresh_cache_locked()
        exp = _token_cache.get("expiresAt") or 0
    return {
        "state": state,
        "expires_at_ms": exp,
        "hours_left": (exp - int(time.time() * 1000)) / 3_600_000 if exp else None,
    }


def _call_tool(tool_name: str, arguments: dict[str, Any]) -> Any:
    """Make a single MCP tools/call request and return the parsed result dict."""
    global _rejected_token
    token = _get_access_token()
    if not token:
        raise RuntimeError("Robinhood MCP token unavailable (expired, rejected or missing)")

    payload = {
        "jsonrpc": "2.0",
        "id": 1,
        "method": "tools/call",
        "params": {"name": tool_name, "arguments": arguments},
    }

    def _post(tok: str) -> requests.Response:
        return requests.post(
            _MCP_URL,
            json=payload,
            headers={
                "Authorization": f"Bearer {tok}",
                "Content-Type": "application/json",
                "Accept": "application/json, text/event-stream",
            },
            timeout=15,
        )

    resp = _post(token)
    if resp.status_code == 401:
        # Claude Code may have stored a newer token: re-read the keychain once.
        with _token_lock:
            _rejected_token = token
            state = _refresh_cache_locked(force=True)
            new_token = _token_cache.get("accessToken") if state == "ok" else None
        if not new_token:
            raise RuntimeError("Robinhood MCP token rejected (401)")
        resp = _post(new_token)
        if resp.status_code == 401:
            with _token_lock:
                _rejected_token = new_token
                _refresh_cache_locked()
            raise RuntimeError("Robinhood MCP token rejected (401)")
    resp.raise_for_status()

    # Response is SSE: "event: message\ndata: {...}\n\n"
    # Skip non-JSON data: lines (keep-alives, event-type annotations) until we find
    # the actual JSON payload.
    text = resp.text.strip()
    for line in text.splitlines():
        if line.startswith("data:"):
            try:
                body = json.loads(line[5:].strip())
            except (json.JSONDecodeError, ValueError):
                continue
            result = body.get("result", {})
            content = result.get("content", [])
            if content:
                return json.loads(content[0]["text"])
            return result.get("structuredContent", {})

    raise ValueError(f"Unexpected MCP response format: {text[:200]}")


def get_technical_indicator(
    symbol: str,
    indicator_type: str,
    interval: str,
    start_time: str,
    *,
    output: str = "latest",
    **kwargs: Any,
) -> dict[str, Any]:
    """Return the latest data-point dict for one technical indicator, or {} on failure.

    Navigates: result["data"]["indicators"][0]["series"][-1]
    """
    args: dict[str, Any] = {
        "symbol": symbol,
        "type": indicator_type,
        "interval": interval,
        "start_time": start_time,
        "output": output,
    }
    args.update(kwargs)
    result = _call_tool("get_equity_technical_indicators", args)
    indicators = result.get("data", result).get("indicators", [])
    if not indicators:
        return {}
    series = indicators[0].get("series", [])
    if not series:
        return {}
    return series[-1] if isinstance(series[-1], dict) else {}


def get_analyst_ratings(symbols: list[str]) -> dict[str, dict[str, Any]]:
    """Return {SYMBOL: {buy_pct, hold_pct, sell_pct, target_avg, target_high, target_low}}."""
    result = _call_tool("get_equity_analyst_ratings", {"symbols": symbols})
    items = result.get("data", {}).get("results", [])
    out: dict[str, dict[str, Any]] = {}
    for item in items:
        sym = item.get("symbol", "")
        ratings = item.get("ratings") or {}
        if not sym or not ratings:
            continue
        n_buy  = int(ratings.get("num_buy_ratings",  0) or 0)
        n_hold = int(ratings.get("num_hold_ratings", 0) or 0)
        n_sell = int(ratings.get("num_sell_ratings", 0) or 0)
        total  = n_buy + n_hold + n_sell

        def _pct(n: int, _t: int = total) -> float | None:
            return round(n / _t, 3) if _t else None

        def _price(key: str, _r: dict = ratings) -> float | None:
            v = _r.get(key)
            try:
                return float(v) if v not in (None, "", "0", "0.0000") else None
            except (TypeError, ValueError):
                return None

        out[sym] = {
            "buy_pct":    _pct(n_buy),
            "hold_pct":   _pct(n_hold),
            "sell_pct":   _pct(n_sell),
            "target_avg": _price("mean_price_target"),
            "target_high": _price("high_price_target"),
            "target_low":  _price("low_price_target"),
        }
    return out


def get_quarterly_financials(symbols: list[str], limit: int = 4) -> dict[str, dict[str, Any]]:
    """Return {SYMBOL: {revenue_growth_pct, net_margin_latest, net_margin_prev, gross_profit_b}}."""
    result = _call_tool("get_financials", {"symbols": symbols, "period": "quarterly", "limit": limit})
    items = result.get("data", {}).get("results", [])
    out: dict[str, dict[str, Any]] = {}
    for item in items:
        sym = item.get("symbol", "")
        periods = item.get("financials") or []
        if not sym or not periods:
            continue

        def _f(p: dict, key: str) -> float | None:
            v = p.get(key)
            try:
                return float(v) if v not in (None, "") else None
            except (TypeError, ValueError):
                return None

        rev0 = _f(periods[0], "revenue")
        rev1 = _f(periods[1], "revenue") if len(periods) > 1 else None
        rev_growth = None
        if rev0 and rev1 and rev1 != 0:
            rev_growth = round((rev0 - rev1) / abs(rev1) * 100, 1)

        gp = _f(periods[0], "gross_profit")
        out[sym] = {
            "revenue_growth_pct": rev_growth,
            "net_margin_latest":  _f(periods[0], "net_margin"),
            "net_margin_prev":    _f(periods[1], "net_margin") if len(periods) > 1 else None,
            "gross_profit_b":     round(gp / 1e9, 2) if gp else None,
        }
    return out


def get_earnings_upcoming(days_forward: int = 10) -> list[dict[str, Any]]:
    """Return upcoming high-cap earnings events as {symbol, report_date, eps_estimate, timing}."""
    result = _call_tool("get_earnings_calendar", {"days": days_forward, "filter": "high_market_cap"})
    items = result.get("data", result)
    if isinstance(items, dict):
        items = items.get("results", items.get("earnings", []))
    out = []
    for item in (items if isinstance(items, list) else []):
        sym = item.get("symbol") or item.get("ticker", "")
        date_str = (
            item.get("report_date")
            or item.get("date")
            or (item.get("report") or {}).get("date", "")
        )
        if not sym or not date_str:
            continue
        out.append({
            "symbol":       sym.upper(),
            "report_date":  date_str[:10],
            "eps_estimate": item.get("eps_estimate") or (item.get("eps") or {}).get("estimate"),
            "timing":       item.get("timing") or (item.get("report") or {}).get("timing"),
        })
    return out


def get_crypto_cost_basis(rhs_account_number: str) -> dict[str, float]:
    """Return {currency_code: cost_basis_usd} from official Robinhood crypto positions."""
    result = _call_tool("get_crypto_positions", {"rhs_account_number": rhs_account_number})
    items = result.get("data", {}).get("results", [])
    out: dict[str, float] = {}
    for item in items:
        code = (item.get("currency") or {}).get("code", "")
        cost_bases = item.get("cost_bases") or []
        if not code or not cost_bases:
            continue
        try:
            cost = float(cost_bases[0].get("direct_cost_basis", 0) or 0)
        except (TypeError, ValueError):
            cost = 0.0
        if cost > 0:
            out[code.upper()] = cost
    return out


def get_politician_trades_for(symbol: str) -> list[dict[str, Any]]:
    """Return recent STOCK Act disclosures for a symbol as normalized dicts."""
    result = _call_tool("get_politician_trades", {"equity_symbol": symbol.upper()})
    items = result.get("data", result)
    if isinstance(items, dict):
        items = items.get("results", items.get("trades", []))
    out = []
    for item in (items if isinstance(items, list) else []):
        out.append({
            "politician":        item.get("politician_name") or item.get("name", ""),
            "transaction_type":  item.get("transaction_type") or item.get("type", ""),
            "amount_range":      item.get("amount_range") or item.get("amount", ""),
            "transaction_date":  item.get("transaction_date") or item.get("date", ""),
        })
    return out


def get_realized_pnl(account_number: str, span: str = "3month") -> dict[str, Any]:
    """Fetch Robinhood's official realized P&L for one account.

    Returns a dict with at least:
      total_returns: float  (negative = loss)
      total_rate:    float  (as a decimal, e.g. -0.055 = -5.5%)
      window:        str

    Raises on network or auth failure — caller should catch and fall back.
    """
    result = _call_tool("get_realized_pnl", {"account_number": account_number, "span": span})
    data = result.get("data", result)
    return {
        "total_returns": float(data.get("total_returns", 0) or 0),
        "total_rate": float(data.get("total_rate_of_return", 0) or 0),
        "window": data.get("window", span),
    }


_popular_list_ids: dict[str, str] = {}   # display name (lowercase) -> list id


def get_popular_list_symbols(display_name: str) -> list[str]:
    """Symbols in one of Robinhood's curated lists (e.g. "Daily movers", "100 most popular").

    Replaces robin_stocks' market-tag helpers (midlands/tags), which Robinhood
    retired in Nov 2026 (HTTP 404).
    """
    key = display_name.strip().lower()
    if key not in _popular_list_ids:
        lists = _call_tool("get_popular_watchlists", {}).get("data", {}).get("lists", [])
        for lst in lists:
            name, list_id = (lst.get("display_name") or "").strip().lower(), lst.get("id")
            if name and list_id:
                _popular_list_ids[name] = list_id
    list_id = _popular_list_ids.get(key)
    if not list_id:
        raise RuntimeError(f"Robinhood list not found: {display_name!r}")
    items = _call_tool("get_watchlist_items", {"list_id": list_id}).get("data", {}).get("items", [])
    return [
        (it.get("symbol") or "").strip().upper()
        for it in items
        if it.get("object_type") == "instrument" and it.get("symbol")
    ]
