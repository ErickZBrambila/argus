"""Buy sizing must leave room for Robinhood's 5% price collar.

Regression: buys were capped at 99% of buying power, so Robinhood rejected them
("You can only purchase 4 shares of AMZN") once its 5% collar was applied.
"""
from __future__ import annotations

import pytest

from argus.engine.autopilot import max_buy_amount


@pytest.mark.parametrize("buying_power", [98.90, 1224.72, 25_000.0])
def test_buy_plus_collar_fits_buying_power(buying_power):
    assert max_buy_amount(buying_power) * 1.05 <= buying_power


def test_dec_28_default_account_amzn_case():
    # Default account had $1,224.72; the old cap ($1,212.47) exceeded the
    # collar-adjusted limit (~$1,166) and was rejected.
    assert max_buy_amount(1224.72) == pytest.approx(1154.74, abs=0.01)
    assert 1224.72 * 0.99 * 1.05 > 1224.72          # old cap: rejected


def test_non_positive_buying_power():
    assert max_buy_amount(0) == 0.0
    assert max_buy_amount(-50) == 0.0
