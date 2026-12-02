"""Wallet models. Bitcoin amounts are in sats; USD amounts are in cents."""

from datetime import datetime
from typing import Any, Dict, List, Optional
from uuid import UUID

from pydantic import Field

from ._base import OuroModel, Page

__all__ = [
    "BitcoinBalance",
    "BitcoinPurchase",
    "BitcoinTransaction",
    "BitcoinTransfer",
    "PendingEarnings",
    "UsageHistory",
    "UsageRecord",
    "UsdBalance",
    "UsdPurchase",
    "UsdTip",
    "UsdTransaction",
    "UsdVerification",
]


class BitcoinBalance(OuroModel):
    balance: int
    available: int
    escrowed: int = 0


class UsdBalance(OuroModel):
    balance_cents: int
    available_cents: int
    pending_cents: int = 0
    escrowed_cents: int = 0
    # The balance splits into top-up credits (spend-only) and earnings;
    # earnings become withdrawable once they clear the hold period.
    credits_cents: int = 0
    earnings_cents: int = 0
    withdrawable_cents: int = 0
    currency: str = "usd"
    # Whether the account is verified with Stripe, as last reported to Ouro.
    # ``money.get_verification()`` asks Stripe for the details.
    onboarded: bool = False
    last_updated: Optional[datetime] = None


class UsdVerification(OuroModel):
    """Stripe's view of the account that receives USD withdrawals."""

    has_account: bool = Field(default=False, alias="hasAccount")
    onboarded: bool = False
    transfers_enabled: bool = Field(default=False, alias="transfersEnabled")
    payouts_enabled: bool = Field(default=False, alias="payoutsEnabled")
    payouts_available_soon: bool = Field(default=False, alias="payoutsAvailableSoon")
    # What Stripe is still waiting on, in its own words
    requirements: List[str] = Field(default_factory=list)


class BitcoinTransaction(OuroModel):
    id: UUID
    type: str
    value: int
    status: str
    user_id: Optional[UUID] = None
    wallet_id: Optional[UUID] = None
    asset_id: Optional[UUID] = None
    action_id: Optional[UUID] = None
    is_external: bool = False
    metadata: Optional[Dict[str, Any]] = None
    created_at: Optional[datetime] = None
    last_updated: Optional[datetime] = None


class UsdTransaction(OuroModel):
    id: UUID
    type: str
    amount_cents: int
    currency: str = "usd"
    status: str
    user_id: Optional[UUID] = None
    recipient_user_id: Optional[UUID] = None
    asset_id: Optional[UUID] = None
    metadata: Optional[Dict[str, Any]] = None
    created_at: Optional[datetime] = None
    updated_at: Optional[datetime] = None


class BitcoinTransfer(OuroModel):
    """A Spark network transfer."""

    id: str
    status: Optional[str] = None
    total_value: Optional[int] = Field(default=None, alias="totalValue")


class UsdTip(OuroModel):
    transaction_id: UUID
    amount_cents: int
    recipient_amount_cents: int
    platform_fee_cents: int = 0


class BitcoinPurchase(OuroModel):
    transfer: BitcoinTransfer
    platform_fee_transfer: Optional[BitcoinTransfer] = None
    platform_fee_sats: int = 0


class UsdPurchase(OuroModel):
    transaction_id: UUID
    price_cents: int
    platform_fee_cents: int = 0
    total_cents: int


class UsageRecord(OuroModel):
    """One metered charge for a pay-per-use route."""

    id: UUID
    user_id: Optional[UUID] = None
    creator_id: Optional[UUID] = None
    asset_id: Optional[UUID] = None
    asset: Optional[Dict[str, Any]] = None
    action_id: Optional[UUID] = None
    quantity: float = 0
    cost_unit: Optional[str] = None
    unit_cost_cents: int = 0
    total_cents: int = 0
    status: Optional[str] = None
    ledger_transaction_id: Optional[UUID] = None
    metadata: Optional[Dict[str, Any]] = None
    created_at: Optional[datetime] = None


class UsageSummary(OuroModel):
    record_count: int = 0
    total_cents: int = 0


class UsageHistory(Page[UsageRecord]):
    summary: UsageSummary = Field(default_factory=UsageSummary)


class PendingEarnings(OuroModel):
    total_pending_cents: int = 0
    in_progress_cents: int = 0
    total_paid_out_cents: int = 0
    total_gross_earnings_cents: int = 0
    platform_fee_percent: float = 0
    assets: List[Dict[str, Any]] = Field(default_factory=list)
