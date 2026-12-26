"""Zero-mock Layer-1 unit tests for PlatformEntityCatalogService and declarative PII masking."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from datetime import UTC, datetime

import pytest

from audit import OperatorAuditEntry, PlatformAuditAction
from authz import ActorType, AuthzDecision, AuthzEffect, AuthzReasonCode
from delivery_ledger import DeliveryLedgerEntry, DeliveryStatus
from http_api import (
    AuthenticatedOperator,
    EntityRecordsFilterDto,
    GenericEntityStorePort,
    OrphanCheckItemDto,
    PiiVisibilityMode,
    PlatformEntityCatalogService,
    WorkflowPipelineContext,
    apply_pii_mask,
    mask_address,
    mask_email,
    mask_name,
    mask_phone,
    serialize_entity_row,
)
from runtime.entity_specs import (
    ColumnDataType,
    EntityColumnSpec,
    EntityExtraFieldSpec,
    EntityFilterColumnSpec,
    EntityStorageTier,
    EntityTableSpec,
    FilterNormalization,
    OrphanCheckRule,
    PiiMaskStrategy,
)
from runtime.read_model_contracts import empty_record_lineage_dict
from seedwork import DomainError, JsonDict, OpsPage, Result

_NOW = datetime(2026, 6, 1, 12, 0, tzinfo=UTC)

_CONTACTS_SPEC = EntityTableSpec(
    entity_key="contacts",
    label="Contacts",
    canonical_entity_type="CONTACT",
    primary_key="contact_code",
    table_name="contacts",
    storage_tier=EntityStorageTier.POSTGRES,
    pii_protected=True,
    connection_id_column="source_connection_id",
    status_column="status",
    extra_filters=(
        EntityFilterColumnSpec(
            param_name="tier",
            column_name="tier",
            normalize=FilterNormalization.UPPER,
            allowed_values=frozenset({"GOLD", "SILVER"}),
            error_code="INVALID_TIER",
        ),
    ),
    columns=(
        EntityColumnSpec("contact_code", "Code", ColumnDataType.STRING, primary=True),
        EntityColumnSpec(
            "full_name", "Name", ColumnDataType.STRING, pii=True, pii_mask=PiiMaskStrategy.NAME
        ),
        EntityColumnSpec(
            "email", "Email", ColumnDataType.STRING, pii=True, pii_mask=PiiMaskStrategy.EMAIL
        ),
        EntityColumnSpec(
            "phone", "Phone", ColumnDataType.STRING, pii=True, pii_mask=PiiMaskStrategy.PHONE
        ),
        EntityColumnSpec(
            "street", "Street", ColumnDataType.STRING, pii=True, pii_mask=PiiMaskStrategy.ADDRESS
        ),
        EntityColumnSpec(
            "ssn", "SSN", ColumnDataType.STRING, pii=True, pii_mask=PiiMaskStrategy.REDACT
        ),
    ),
    extra_serialized_fields=(
        EntityExtraFieldSpec("source_connection_id"),
        EntityExtraFieldSpec("secret_note", pii_mask=PiiMaskStrategy.REDACT),
    ),
)


class _InMemoryStore(GenericEntityStorePort):
    def __init__(self, rows: tuple[Mapping[str, object], ...]) -> None:
        self._rows = rows

    async def count_entities(self, specs: Sequence[EntityTableSpec]) -> Mapping[str, int]:
        return {s.entity_key: len(self._rows) for s in specs}

    async def list_rows(
        self,
        spec: EntityTableSpec,
        *,
        query: str | None,
        connection_id: str | None,
        status: str | None,
        extra_filters: Mapping[str, str],
        limit: int,
        offset: int,
    ) -> OpsPage[Mapping[str, object]]:
        _ = (spec, query, status, extra_filters)
        filtered = [
            r
            for r in self._rows
            if connection_id is None or r.get("source_connection_id") == connection_id
        ]
        return OpsPage(items=tuple(filtered[offset : offset + limit]), total_count=len(filtered))

    async def get_row_by_id(
        self, spec: EntityTableSpec, *, record_id: str
    ) -> Mapping[str, object] | None:
        _ = spec
        return next(
            (r for r in self._rows if record_id in (r.get("id"), r.get("contact_code"))), None
        )

    async def run_orphan_checks(
        self, rules: Sequence[OrphanCheckRule]
    ) -> tuple[OrphanCheckItemDto, ...]:
        return tuple(
            OrphanCheckItemDto(
                check_key=r.check_key,
                label=r.label,
                source_entity_key=r.source_entity_key,
                target_entity_key=r.target_entity_key,
                orphan_count=2,
                sample_keys=("K-1", "K-2"),
            )
            for r in rules
        )


class _InMemoryAuditStore:
    def __init__(self) -> None:
        self.entries: list[OperatorAuditEntry] = []

    async def ping(self) -> bool:
        return True

    async def list_deliveries(
        self,
        *,
        target_system: str | None = None,
        status: DeliveryStatus | str | None = None,
        correlation_id: str | None = None,
        external_ack_id: str | None = None,
        from_utc: datetime | None = None,
        to_utc: datetime | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> OpsPage[DeliveryLedgerEntry]:
        _ = (
            target_system,
            status,
            correlation_id,
            external_ack_id,
            from_utc,
            to_utc,
            limit,
            offset,
        )
        return OpsPage(items=(), total_count=0)

    async def get_delivery_by_id(self, delivery_id: str) -> DeliveryLedgerEntry | None:
        _ = delivery_id
        return None

    async def append_audit_log(
        self, entry: OperatorAuditEntry
    ) -> Result[OperatorAuditEntry, DomainError]:
        self.entries.append(entry)
        return Result.ok(entry)

    async def list_audit_log(
        self,
        *,
        actor_subject: str | None = None,
        action: str | None = None,
        resource_type: str | None = None,
        resource_id: str | None = None,
        from_utc: datetime | None = None,
        to_utc: datetime | None = None,
        limit: int = 100,
        offset: int = 0,
    ) -> OpsPage[OperatorAuditEntry]:
        _ = (actor_subject, action, resource_type, resource_id, from_utc, to_utc, limit, offset)
        return OpsPage(items=tuple(self.entries), total_count=len(self.entries))

    async def get_platform_workflow_context(
        self, *, workflow_id: str, workflow_type: str
    ) -> WorkflowPipelineContext:
        _ = (workflow_id, workflow_type)
        return WorkflowPipelineContext()


def _operator() -> AuthenticatedOperator:
    return AuthenticatedOperator(
        subject="usr_admin",
        org_unit_id="org_root",
        actor_type=ActorType.HUMAN,
        decision=AuthzDecision(
            effect=AuthzEffect.ALLOW,
            reason_code=AuthzReasonCode.ALLOWED_BY_RBAC,
            effective_role_ids=("admin",),
        ),
        client_ip="127.0.0.1",
        roles=("admin",),
    )


@pytest.mark.unit
def test_pii_masking_helpers_apply_declared_strategies() -> None:
    assert mask_name("Ada Lovelace") == "A*** L***"
    assert mask_email("ada@example.org") == "ad***@example.org"
    assert mask_phone("+1 (555) 123-4567") == "***-***-4567"
    assert mask_address("42 Baker Street") == "*** Baker Street"
    assert apply_pii_mask("secret", PiiMaskStrategy.REDACT) is None
    assert apply_pii_mask("visible", PiiMaskStrategy.NONE) == "visible"

    raw: dict[str, object] = {
        "id": "cnt_1",
        "contact_code": "C-100",
        "full_name": "Ada Lovelace",
        "email": "ada@example.org",
        "phone": "555-123-4567",
        "street": "42 Baker Street",
        "ssn": "999-99-9999",
        "source_connection_id": "conn_1",
        "secret_note": "private",
    }
    masked = serialize_entity_row(raw, _CONTACTS_SPEC, visibility_mode=PiiVisibilityMode.MASKED)
    assert masked["full_name"] == "A*** L***"
    assert masked["email"] == "ad***@example.org"
    assert masked["phone"] == "***-***-4567"
    assert masked["street"] == "*** Baker Street"
    assert masked["ssn"] is None
    assert masked["secret_note"] is None

    unmasked = serialize_entity_row(raw, _CONTACTS_SPEC, visibility_mode=PiiVisibilityMode.UNMASKED)
    assert unmasked["full_name"] == "Ada Lovelace"
    assert unmasked["ssn"] == "999-99-9999"
    assert unmasked["secret_note"] == "private"


@pytest.mark.unit
@pytest.mark.asyncio
async def test_platform_entity_catalog_lists_audits_unmasked_records() -> None:
    row: dict[str, object] = {
        "id": "cnt_1",
        "contact_code": "C-100",
        "full_name": "Ada Lovelace",
        "email": "ada@example.org",
        "phone": "555-123-4567",
        "street": "42 Baker Street",
        "ssn": "999-99-9999",
        "source_connection_id": "conn_1",
        "secret_note": "private",
    }
    audit_store = _InMemoryAuditStore()
    svc = PlatformEntityCatalogService(
        specs=(_CONTACTS_SPEC,),
        orphan_rules=(
            OrphanCheckRule(
                check_key="contacts_missing_org",
                label="Contacts missing organization",
                source_entity_key="contacts",
                target_entity_key="orgs",
                source_table="contacts",
                source_key_column="contact_code",
                source_fk_column="org_code",
                target_table="orgs",
                target_key_column="org_code",
            ),
        ),
        entity_store=_InMemoryStore((row,)),
        audit_store=audit_store,
        clock=lambda: _NOW,
    )

    entities_res = await svc.list_entities()
    assert entities_res.is_ok
    assert entities_res.unwrap()[0].total_count == 1

    bad_filter = await svc.list_entity_records(
        EntityRecordsFilterDto(entity_key="contacts", extra_filters={"tier": "BRONZE"}),
        operator=_operator(),
    )
    assert bad_filter.is_err
    assert bad_filter.unwrap_err().code == "INVALID_TIER"

    unmasked_res = await svc.list_entity_records(
        EntityRecordsFilterDto(
            entity_key="contacts",
            visibility_mode=PiiVisibilityMode.UNMASKED,
        ),
        operator=_operator(),
    )
    assert unmasked_res.is_ok
    page = unmasked_res.unwrap()
    assert page.pii_masked is False
    assert page.rows[0]["full_name"] == "Ada Lovelace"
    assert len(audit_store.entries) == 1
    assert audit_store.entries[0].action == PlatformAuditAction.PII_RECORD_VIEW.value

    detail_res = await svc.get_entity_record_detail(
        entity_key="contacts",
        record_id="C-100",
        visibility_mode=PiiVisibilityMode.MASKED,
        operator=_operator(),
    )
    assert detail_res.is_ok
    detail = detail_res.unwrap()
    assert detail.pii_masked is True
    assert detail.data["full_name"] == "A*** L***"
    assert detail.lineage == empty_record_lineage_dict()

    orphan_res = await svc.get_orphan_quality_report()
    assert orphan_res.is_ok
    assert orphan_res.unwrap().total_orphan_count == 2


@pytest.mark.unit
@pytest.mark.asyncio
async def test_platform_entity_catalog_invokes_lineage_resolver_on_detail() -> None:
    row: dict[str, object] = {
        "id": "cnt_1",
        "contact_code": "C-100",
        "full_name": "Ada Lovelace",
        "email": None,
        "phone": None,
        "street": None,
        "ssn": None,
        "source_connection_id": "conn_1",
        "secret_note": None,
    }

    class _StubLineage:
        async def resolve_record_lineage(
            self,
            *,
            entity_key: str,
            record_id: str,
            raw_row: Mapping[str, object],
            pii_masked: bool,
            non_pii_lineage_payload: bool,
            pii_protected: bool,
        ) -> JsonDict:
            _ = (raw_row, pii_masked, non_pii_lineage_payload, pii_protected)
            return {"entity_key": entity_key, "resolved_id": record_id}

    svc = PlatformEntityCatalogService(
        specs=(_CONTACTS_SPEC,),
        entity_store=_InMemoryStore((row,)),
        lineage_resolver=_StubLineage(),
    )
    res = await svc.get_entity_record_detail(
        entity_key="contacts",
        record_id="C-100",
        visibility_mode=PiiVisibilityMode.MASKED,
        operator=_operator(),
    )
    assert res.is_ok
    assert res.unwrap().lineage == {"entity_key": "contacts", "resolved_id": "cnt_1"}
