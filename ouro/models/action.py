import logging
from datetime import datetime
from typing import Any, Dict, List, Literal, Optional
from uuid import UUID

from pydantic import Field

from ouro._constants import DEFAULT_POLL_INTERVAL, DEFAULT_POLL_TIMEOUT

from ._base import OuroModel, Page
from .asset import AssetRef, UserProfile

log = logging.getLogger(__name__)

ActionStatus = Literal[
    "queued", "in-progress", "timed-out", "success", "error", "cancelled"
]


class ActionLog(OuroModel):
    """A log entry emitted while a route action is running."""

    id: UUID
    action_id: Optional[UUID] = None
    user_id: Optional[UUID] = None
    asset_id: Optional[UUID] = None
    event_type: Optional[str] = None
    level: Optional[str] = None
    message: Optional[str] = None
    origin: Optional[str] = None
    source: Optional[str] = None
    client: Optional[str] = None
    sdk: Optional[str] = None
    api_key_name: Optional[str] = None
    metadata: Optional[Dict[str, Any]] = None
    created_at: Optional[datetime] = None
    user: Optional[UserProfile] = None
    asset: Optional[AssetRef] = None


class ActionCancel(OuroModel):
    """What ``POST /actions/{id}/cancel`` reports.

    ``status`` is ``"cancelling"`` while the service stops the run (the action
    stays ``in-progress`` with ``cancel_requested_at`` set) or ``"cancelled"``
    when Ouro finished it on the spot. ``signal_delivered`` is false when the
    service didn't accept the signal; Ouro then finishes the run itself after
    a grace period. Runtime-priced runs are billed for the seconds up to
    ``cancel_requested_at``; anything else is free.
    """

    action_id: UUID
    status: Literal["cancelling", "cancelled"]
    signal_delivered: bool = False
    cancel_requested_at: Optional[datetime] = None


class Action(OuroModel):
    """Represents an action (route execution) in the Ouro system."""

    id: UUID
    route_id: UUID
    route_revision: Optional[UUID] = None
    effective_parameters: Optional[Dict[str, Any]] = None
    freshness: Optional[Literal["current", "changed", "unavailable", "unknown"]] = None
    user_id: UUID
    status: ActionStatus
    input_asset_id: Optional[UUID] = None
    output_asset_id: Optional[UUID] = None
    response: Optional[Any] = None
    metadata: Optional[Dict[str, Any]] = None
    side_effects: Optional[bool] = None
    created_at: Optional[datetime] = None
    started_at: Optional[datetime] = None
    # When the upstream service first responded (200 or 202). For sync routes
    # this is approximately equal to ``finished_at``; for async routes the
    # gap between ``ack_at`` and ``finished_at`` is the out-of-band wait
    # time the upstream took to complete after acknowledging the request.
    ack_at: Optional[datetime] = None
    # HTTP status code returned by the upstream service at ack time.
    upstream_status_code: Optional[int] = None
    finished_at: Optional[datetime] = None
    last_updated: Optional[datetime] = None
    # Set when the user asked to cancel the run. While the status is still
    # ``in-progress`` the service is stopping it; it ends as ``cancelled``.
    cancel_requested_at: Optional[datetime] = None

    input_asset: Optional[AssetRef] = None
    input_assets: Optional[List[Dict[str, Any]]] = None
    output_asset: Optional[AssetRef] = None
    # Named outputs: ``[{"name": ..., "asset": {...}}]``.
    output_assets: Optional[List[Dict[str, Any]]] = None
    route: Optional[Dict[str, Any]] = None
    user: Optional[UserProfile] = None
    # Per-call billing record for monetized pay-per-use USD routes. NULL when
    # the route is free, paid in BTC, or the caller doesn't have visibility
    # into the charge. Shape: {id, total_cents, unit_cost_cents, quantity,
    # cost_unit, status, stripe_invoice_id, created_at}.
    usage_record: Optional[Dict[str, Any]] = None
    # BTC charges produced by this action — buyer "route_usage" (negative
    # sats) and seller "route_revenue" (positive sats). RLS filters to rows
    # visible to the caller, so usually 0 or 1 row. Each row has
    # {id, type, value, status, metadata, created_at}.
    btc_charges: Optional[List[Dict[str, Any]]] = None

    @property
    def is_complete(self) -> bool:
        """Check if the action has finished polling."""
        return self.status in ("success", "error", "timed-out", "cancelled")

    @property
    def is_pending(self) -> bool:
        """Check if the action is still queued or in progress."""
        return self.status in ("queued", "in-progress")

    @property
    def is_success(self) -> bool:
        """Check if the action completed successfully."""
        return self.status == "success"

    @property
    def is_error(self) -> bool:
        """Check if the action failed."""
        return self.status == "error"

    @property
    def is_timed_out(self) -> bool:
        """Check if Ouro gave up on the action after the service went silent.

        This is final: the run is recorded as not having succeeded, its charge
        is released, and a late result is not accepted. Not to be confused
        with a wait running out (``TimeoutError`` from ``wait`` /
        ``poll_action``), after which the action is still running.
        """
        return self.status == "timed-out"

    @property
    def is_cancelled(self) -> bool:
        """Check if the run was cancelled. Final, and not a failure."""
        return self.status == "cancelled"

    @property
    def is_cancelling(self) -> bool:
        """Check if a cancel was requested and the service is still stopping."""
        return self.is_pending and self.cancel_requested_at is not None

    @property
    def duration_seconds(self) -> Optional[float]:
        """Wall-clock seconds from start (or creation) to finish, when completed."""
        start = self.started_at or self.created_at
        if not start or not self.finished_at:
            return None
        return max((self.finished_at - start).total_seconds(), 0.0)

    @property
    def cost(self) -> Optional[Dict[str, Any]]:
        """Normalized cost record for this run, or ``None`` if free / unbilled.

        Reads ``usage_record`` (USD billed), ``btc_charges`` (BTC billed), or
        ``metadata["waived_charge"]`` (list price of a free run on a paid
        route, with ``waived: True``).
        """
        if isinstance(self.usage_record, dict) and self.usage_record:
            ur = self.usage_record
            total_cents = ur.get("total_cents")
            cost: Dict[str, Any] = {
                "currency": "usd",
                "total_cents": total_cents,
                "total_usd": (
                    round(total_cents / 100, 4) if total_cents is not None else None
                ),
                "unit_cost_cents": ur.get("unit_cost_cents"),
                "quantity": ur.get("quantity"),
                "cost_unit": ur.get("cost_unit"),
                "status": ur.get("status"),
                "waived": False,
            }
            return {k: v for k, v in cost.items() if v is not None}

        if self.btc_charges:
            usage = next(
                (c for c in self.btc_charges if isinstance(c, dict) and c.get("type") == "route_usage"),
                None,
            )
            revenue = next(
                (c for c in self.btc_charges if isinstance(c, dict) and c.get("type") == "route_revenue"),
                None,
            )
            primary = usage or revenue
            if primary:
                raw_value = primary.get("value")
                sats = abs(int(raw_value)) if raw_value is not None else None
                cost = {
                    "currency": "btc",
                    "sats": sats,
                    "direction": "charged" if usage else "earned",
                    "status": primary.get("status"),
                    "waived": False,
                }
                return {k: v for k, v in cost.items() if v is not None}

        waived = (self.metadata or {}).get("waived_charge")
        if isinstance(waived, dict) and waived:
            currency = waived.get("currency")
            amount = waived.get("amount")
            cost = {
                "currency": currency,
                "quantity": waived.get("quantity"),
                "cost_unit": waived.get("cost_unit"),
                "runtime": waived.get("runtime"),
                "waived": True,
            }
            if currency == "usd" and amount is not None:
                cost["total_cents"] = amount
                cost["total_usd"] = round(amount / 100, 4)
            elif currency == "btc" and amount is not None:
                cost["sats"] = abs(int(amount))
            return {k: v for k, v in cost.items() if v is not None}

        return None

    @property
    def cost_usd(self) -> Optional[float]:
        """USD cost of this run in dollars (billed, or list price if waived)."""
        cost = self.cost
        if not cost or cost.get("currency") != "usd":
            return None
        return cost.get("total_usd")

    @property
    def final_data(self) -> Any:
        """The response payload with output assets merged in, as plain data.

        Output assets are merged into the response under their declared output
        name (e.g. ``{"report": {...}}`` for a route declaring a ``report``
        output). Legacy single-output routes merge under the asset type
        instead (e.g. ``{"dataset": {...}}``). Otherwise the raw ``response``
        is returned unchanged.
        """
        response_data = self.response
        if self.output_assets:
            if not isinstance(response_data, dict):
                response_data = (
                    {"_raw": response_data} if response_data is not None else {}
                )
            for output in self.output_assets:
                name = output.get("name")
                asset = output.get("asset") or output
                if name and isinstance(asset, dict):
                    response_data[name] = asset
        elif self.output_asset:
            if not isinstance(response_data, dict):
                response_data = (
                    {"_raw": response_data} if response_data is not None else {}
                )
            if self.output_asset.asset_type:
                response_data[self.output_asset.asset_type] = (
                    self.output_asset.model_dump(mode="json")
                )
        return response_data

    def log(
        self,
        message: str,
        *,
        level: str = "info",
        asset_id: Optional[str] = None,
    ) -> None:
        """Post a log message to this action.

        Args:
            message: The log message text.
            level: Log level — "info", "warning", or "error" (default: "info").
            asset_id: Asset ID to associate with the log.
                Defaults to this action's route_id.
        """
        ouro = self._require_client()
        payload: Dict[str, Any] = {
            "message": message,
            "level": level,
            "asset_id": asset_id or str(self.route_id),
        }
        try:
            ouro.client.post(f"/actions/{self.id}/log", json=payload)
        except Exception as e:
            log.warning(
                "Failed to post action log (action_id=%s): %s",
                self.id,
                e,
                exc_info=True,
            )

    def read_logs(
        self,
        *,
        level: Optional[str] = None,
        limit: int = 100,
        offset: int = 0,
        sort_order: str = "desc",
        chronological: Optional[bool] = None,
    ) -> Page[ActionLog]:
        """Read logs for this action."""
        return self._require_client().routes.get_action_logs(
            str(self.id),
            level=level,
            limit=limit,
            offset=offset,
            sort_order=sort_order,
            chronological=chronological,
        )

    def cancel(self) -> ActionCancel:
        """Ask Ouro to cancel this run. Only the user who ran it can.

        Updates ``cancel_requested_at`` (and ``status`` when the run finished
        on the spot) in place. Call :meth:`wait` to follow it to
        ``cancelled``.

        Raises:
            ConflictError: ``code`` says why: ``action_not_started`` (queued;
                try again shortly), ``action_finished``, or
                ``cancel_unsupported`` (the route declares no cancel path).
            NotFoundError: No such action, or someone else's.
        """
        result = self._require_client().routes.cancel_action(str(self.id))
        if result.cancel_requested_at is not None:
            self.cancel_requested_at = result.cancel_requested_at
        if result.status == "cancelled":
            self.status = "cancelled"
        return result

    def refresh(self) -> "Action":
        """Re-fetch this action from the server and update it in place."""
        updated = self._require_client().routes.retrieve_action(str(self.id))
        for field in type(self).model_fields:
            setattr(self, field, getattr(updated, field))
        return self

    def wait(
        self,
        *,
        poll_interval: float = DEFAULT_POLL_INTERVAL,
        timeout: Optional[float] = DEFAULT_POLL_TIMEOUT,
        raise_on_error: bool = True,
    ) -> "Action":
        """
        Wait for this action to complete by polling.

        Same defaults and behavior as ``ouro.routes.poll_action``.

        Args:
            poll_interval: Seconds between status checks (default: 10.0). The
                first checks come sooner, backing off to this interval.
            timeout: Maximum seconds to wait (default: 600). None = wait forever.
            raise_on_error: If True, raise when the action status is 'error'

        Returns:
            The completed Action

        Raises:
            TimeoutError: If ``timeout`` passes first. The action is still
                running; call ``wait`` again for the result.
            RouteExecutionError: If the action ended in error (or its
                ``ExternalServiceError`` subclass when the service failed)
                and ``raise_on_error`` is true.
        """
        return self._require_client().routes.poll_action(
            str(self.id),
            poll_interval=poll_interval,
            timeout=timeout,
            raise_on_error=raise_on_error,
        )


class AssetActions(OuroModel):
    """Route actions linked to one asset, in both directions."""

    created_by: Optional[Action] = None
    as_input: List[Action] = Field(default_factory=list)
    has_more: bool = False
