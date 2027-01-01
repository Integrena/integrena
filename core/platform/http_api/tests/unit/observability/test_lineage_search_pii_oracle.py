"""Pure unit tests for Root-1 PlatformLineageSearchService PII oracle guard & diagnosis."""

from __future__ import annotations

from datetime import UTC, datetime

import pytest

from audit import RawEventAudit, RawEventStatus
from delivery_ledger import DeliveryLedgerEntry, DeliveryStatus, DeliveryTransport
from entity_map import (
    GemLifecycleState,
    GemOperation,
    GemSyncStatus,
    GlobalEntityMapEntry,
)
from http_api.observability.lineage_search import (
    _build_diagnosis,
    searchable_columns_for_visibility,
)
from runtime.entity_specs import (
    ColumnDataType,
    EntityColumnSpec,
    EntityExtraFieldSpec,
    EntityRelationshipSpec,
    EntityStorageTier,
    EntityTableSpec,
    HealthKpiSpec,
    KpiAggregation,
    PiiMaskStrategy,
    PiiVisibilityMode,
    RelationshipDirection,
)

_NOW = datetime(2027, 1, 1, 12, 0, tzinfo=UTC)


def _pii_spec() -> EntityTableSpec:
    return EntityTableSpec(
        entity_key="customers",
        label="Customers",
        canonical_entity_type="CUSTOMER",
        primary_key="account_number",
        table_name="customers",
        storage_tier=EntityStorageTier.POSTGRES,
        pii_protected=True,
        search_columns=("account_number", "full_name", "email", "secret_note"),
        columns=(
            EntityColumnSpec("account_number", "Account", ColumnDataType.STRING, primary=True),
            EntityColumnSpec("full_name", "Full Name", ColumnDataType.STRING, pii=True),
            EntityColumnSpec("email", "Email", ColumnDataType.STRING, pii=True),
        ),
        extra_serialized_fields=(
            EntityExtraFieldSpec("secret_note", pii_mask=PiiMaskStrategy.REDACT),
        ),
        relationships=(
            EntityRelationshipSpec(
                target_entity_key="orders",
                source_column="account_number",
                target_column="account_number",
                label="Orders",
                direction=RelationshipDirection.CHILD,
            ),
        ),
    )


@pytest.mark.unit
def test_searchable_columns_excludes_pii_when_masked_prevents_oracle() -> None:
    spec = _pii_spec()
    masked_cols = searchable_columns_for_visibility(spec, visibility_mode=PiiVisibilityMode.MASKED)
    assert masked_cols == ("account_number",)

    unmasked_cols = searchable_columns_for_visibility(
        spec, visibility_mode=PiiVisibilityMode.UNMASKED
    )
    assert unmasked_cols == ("account_number", "full_name", "email", "secret_note")


@pytest.mark.unit
def test_build_diagnosis_prioritizes_delivery_failure_then_quarantine_then_gem() -> None:
    failed_dlv = DeliveryLedgerEntry(
        id="ig_dlv_1",
        idempotency_key="idem-1",
        target_system="erp_cloud",
        transport=DeliveryTransport.REST,
        entity_type="ORDER",
        entity_id="ord-1",
        status=DeliveryStatus.FAILED,
        payload_sha256="a" * 64,
        record_count=1,
        error_detail="Upstream HTTP 503",
        created_at_utc=_NOW,
        updated_at_utc=_NOW,
    )
    quarantined = RawEventAudit(
        id="ig_raw_1",
        source_system="crm",
        event_type="customer.sync",
        payload_sha256="b" * 64,
        payload_bytes=128,
        status=RawEventStatus.QUARANTINED,
        quarantine_reason_code="MISSING_KEY",
        remediation_hint="Provide account_number.",
        received_at_utc=_NOW,
    )
    failed_gem = GlobalEntityMapEntry(
        id="ig_gem_1",
        group_id="ig_grp_1",
        connection_id="ig_con_1",
        external_system="crm",
        external_entity="Account",
        external_id="EXT-1",
        entity_type="CUSTOMER",
        canonical_row_id="rec-1",
        lifecycle_state=GemLifecycleState.ACTIVE,
        last_operation=GemOperation.CREATE,
        sync_status=GemSyncStatus.FAILED,
        last_error_summary="External API rejected payload.",
        created_at_utc=_NOW,
        updated_at_utc=_NOW,
    )

    err_diag = _build_diagnosis(
        matched_count=1,
        raw_events=(quarantined,),
        deliveries=(failed_dlv,),
        traces=(),
        gem_entries=(failed_gem,),
    )
    assert err_diag["severity"] == "ERROR"
    assert err_diag["has_failures"] is True
    assert "erp_cloud" in str(err_diag["headline"])
    assert err_diag["remediation_hint"] == "Upstream HTTP 503"

    warn_raw = _build_diagnosis(
        matched_count=1,
        raw_events=(quarantined,),
        deliveries=(),
        traces=(),
        gem_entries=(failed_gem,),
    )
    assert warn_raw["severity"] == "WARNING"
    assert warn_raw["remediation_hint"] == "Provide account_number."

    warn_gem = _build_diagnosis(
        matched_count=1,
        raw_events=(),
        deliveries=(),
        traces=(),
        gem_entries=(failed_gem,),
    )
    assert warn_gem["severity"] == "WARNING"
    assert warn_gem["remediation_hint"] == "External API rejected payload."

    info_empty = _build_diagnosis(
        matched_count=0, raw_events=(), deliveries=(), traces=(), gem_entries=()
    )
    assert info_empty["severity"] == "INFO"
    assert info_empty["has_failures"] is False

    healthy = _build_diagnosis(
        matched_count=2, raw_events=(), deliveries=(), traces=(), gem_entries=()
    )
    assert healthy["severity"] == "HEALTHY"
    assert healthy["has_failures"] is False
    assert isinstance(healthy["remediation_hint"], str) and healthy["remediation_hint"]


@pytest.mark.unit
def test_health_kpi_spec_contract_defaults() -> None:
    kpi = HealthKpiSpec(
        key="open_tickets",
        label="Open Tickets",
        entity_key="tickets",
        filter_column="status",
        filter_values=("OPEN",),
        aggregation=KpiAggregation.COUNT,
        severity_threshold=1,
    )
    assert kpi.window_hours is None
    assert kpi.aggregation is KpiAggregation.COUNT
    assert kpi.severity_threshold == 1
