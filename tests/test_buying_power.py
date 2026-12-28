"""Spendable buying power must use Robinhood's real limits, not the inflated top-level field."""
from __future__ import annotations

from argus.broker.robinhood import spendable_buying_power
from argus.engine.autopilot import max_buy_amount


def test_margin_account_dec_28_payload():
    # Default account, Dec 28 2026: top-level buying_power was $7,363.90 with
    # only $1,224.72 actually spendable (margin_limit 0).
    profile = {
        "type": "margin",
        "buying_power": "7363.9023",
        "cash_available_for_withdrawal": "1224.7200",
        "margin_balances": {
            "overnight_buying_power": "1224.7200",
            "day_trade_buying_power": "1224.7200",
            "margin_limit": "0.0000",
        },
    }
    assert spendable_buying_power(profile) == 1224.72


def test_cash_account_uses_buying_power():
    assert spendable_buying_power({"type": "cash", "buying_power": "0.9900"}) == 0.99


def test_missing_fields_fall_back_to_withdrawable_cash():
    assert spendable_buying_power({"cash_available_for_withdrawal": "50.00"}) == 50.0
    assert spendable_buying_power({}) == 0.0


def test_dec_28_amzn_order_now_fits():
    bp = spendable_buying_power({"buying_power": "7363.9023",
                                 "margin_balances": {"overnight_buying_power": "1224.72"}})
    amzn_ask = 273.08
    qty = max_buy_amount(bp) / amzn_ask
    assert qty * amzn_ask * 1.05 <= 1224.72
