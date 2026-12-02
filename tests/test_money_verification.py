from __future__ import annotations

import unittest

from ouro.models import UsdBalance, UsdVerification
from ouro.resources.money import Money

from test_route_actions import _FakeOuro, _FakeResponse

_BALANCE = {
    "balance_cents": 2500,
    "available_cents": 2000,
    "withdrawable_cents": 1500,
    "currency": "usd",
    "onboarded": True,
}

_STATUS = {
    "hasAccount": True,
    "onboarded": False,
    "transfersEnabled": False,
    "payoutsEnabled": False,
    "payoutsAvailableSoon": False,
    "requirements": ["Provide a bank account"],
}


class TestMoneyVerification(unittest.TestCase):
    def test_balance_says_whether_the_account_is_verified(self) -> None:
        ouro = _FakeOuro([_FakeResponse({"data": _BALANCE})])

        balance = Money(ouro).get_balance("usd")

        self.assertIsInstance(balance, UsdBalance)
        self.assertTrue(balance.onboarded)
        self.assertEqual(ouro.client.requests[0]["path"], "/stripe/wallet/balance")

    def test_verification_reads_stripes_status(self) -> None:
        ouro = _FakeOuro([_FakeResponse({"data": _STATUS})])

        status = Money(ouro).get_verification()

        self.assertIsInstance(status, UsdVerification)
        self.assertTrue(status.has_account)
        self.assertFalse(status.transfers_enabled)
        self.assertEqual(status.requirements, ["Provide a bank account"])
        self.assertEqual(ouro.client.requests[0]["path"], "/stripe/merchant/status")


if __name__ == "__main__":
    unittest.main()
