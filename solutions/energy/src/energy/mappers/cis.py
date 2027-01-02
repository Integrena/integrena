"""Pure CIS/ERP billing-status wire JSON -> Energy MeterBillingStatusSnapshot mapper."""

from __future__ import annotations

from collections.abc import Mapping

from energy.domain.rules import MeterBillingStatusSnapshot
from seedwork import JsonDict


def map_cis_wire_to_billing_snapshots(
    wire_by_account: Mapping[str, JsonDict],
) -> dict[str, MeterBillingStatusSnapshot]:
    """Translate plain CIS billing wire dicts into Energy ``MeterBillingStatusSnapshot``s."""
    return {
        acct: MeterBillingStatusSnapshot(
            account_number=str(payload.get("account_number") or acct),
            is_paid_in_full=bool(payload.get("is_paid_in_full", False)),
            is_life_support=bool(payload.get("is_life_support", False)),
            is_critical_infrastructure=bool(payload.get("is_critical_infrastructure", False)),
            has_active_dispute_or_payment_plan=bool(
                payload.get("has_active_dispute_or_payment_plan", False)
            ),
            live_check_succeeded=True,
        )
        for acct, payload in wire_by_account.items()
    }


__all__ = ["map_cis_wire_to_billing_snapshots"]
