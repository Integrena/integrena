"""Pure CIS/ERP billing-status wire DTO -> Energy MeterBillingStatusSnapshot mapper."""

from __future__ import annotations

from collections.abc import Mapping

from connectors.apps.sap_isu.entities.billing_status import CisBillingAccountWireDto
from energy.domain.rules import MeterBillingStatusSnapshot


def map_cis_wire_to_billing_snapshots(
    wire_by_account: Mapping[str, CisBillingAccountWireDto],
) -> dict[str, MeterBillingStatusSnapshot]:
    """Translate Root-2 CIS billing wire DTOs into Energy ``MeterBillingStatusSnapshot``s."""
    return {
        acct: MeterBillingStatusSnapshot(
            account_number=dto.account_number,
            is_paid_in_full=dto.is_paid_in_full,
            is_life_support=dto.is_life_support,
            is_critical_infrastructure=dto.is_critical_infrastructure,
            has_active_dispute_or_payment_plan=dto.has_active_dispute_or_payment_plan,
            live_check_succeeded=True,
        )
        for acct, dto in wire_by_account.items()
    }


__all__ = ["map_cis_wire_to_billing_snapshots"]
