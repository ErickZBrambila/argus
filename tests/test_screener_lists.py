"""Robinhood curated lists via MCP (replacing retired midlands/tags endpoints)."""
from __future__ import annotations

import pytest

import argus.broker.robinhood_mcp as m


@pytest.fixture
def fake_mcp(monkeypatch):
    calls = []

    def fake_call(tool, args):
        calls.append(tool)
        if tool == "get_popular_watchlists":
            return {"data": {"lists": [
                {"id": "L1", "display_name": "Daily movers"},
                {"id": "L2", "display_name": "100 most popular"},
            ]}}
        assert tool == "get_watchlist_items"
        return {"data": {"items": [
            {"object_type": "instrument", "symbol": "nvda"},
            {"object_type": "currency_pair", "symbol": "BTC"},   # not a stock
            {"object_type": "instrument", "symbol": ""},
            {"object_type": "instrument", "symbol": "AAPL"},
        ]}}

    monkeypatch.setattr(m, "_call_tool", fake_call)
    monkeypatch.setattr(m, "_popular_list_ids", {})
    return calls


def test_returns_stock_symbols_only(fake_mcp):
    assert m.get_popular_list_symbols("Daily movers") == ["NVDA", "AAPL"]


def test_list_ids_are_cached(fake_mcp):
    m.get_popular_list_symbols("daily movers")
    m.get_popular_list_symbols("100 Most Popular")
    assert fake_mcp.count("get_popular_watchlists") == 1


def test_unknown_list_raises(fake_mcp):
    with pytest.raises(RuntimeError):
        m.get_popular_list_symbols("Nope")
