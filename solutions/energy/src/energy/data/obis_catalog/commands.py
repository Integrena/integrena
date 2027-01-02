"""Co-located CQRS single-item CRUD commands for the OBIS Code Catalog."""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime

from audit import (
    OperatorAuditActorPort,
    OperatorAuditLogAppenderPort,
    append_operator_audit,
    validate_audit_resource_id,
    validate_operator_reason,
)
from energy.domain.models import (
    STANDARD_VENDOR_SCOPE_LABEL,
    EnergyAuditAction,
    ObisCatalogErrorCode,
    ObisCatalogProviderPort,
    ObisCatalogRepositoryPort,
    ObisCategory,
    ObisCodeDefinition,
)
from seedwork import (
    UNSET,
    ConflictError,
    DomainError,
    NotFoundError,
    Result,
    UnsetType,
    utc_now,
)

OBIS_AUDIT_RESOURCE_TYPE = "obis_code_definition"


def _not_found(definition_id: str, *, already_deleted: bool = False) -> NotFoundError:
    msg = (
        f"OBIS code definition '{definition_id}' was already deleted."
        if already_deleted
        else f"OBIS code definition '{definition_id}' was not found."
    )
    return NotFoundError(
        code=ObisCatalogErrorCode.OBIS_CODE_NOT_FOUND.value,
        message=msg,
        remediation_hint="Verify the definition ID from GET /api/v1/obis-codes.",
    )


def _validate_reason_and_id(
    reason: str, definition_id: str
) -> Result[tuple[str, str], DomainError]:
    reason_res = validate_operator_reason(reason)
    if reason_res.is_err:
        return Result.fail(reason_res.unwrap_err())
    id_res = validate_audit_resource_id(
        definition_id,
        field_name="definition_id",
        code=ObisCatalogErrorCode.INVALID_OBIS_DEFINITION.value,
    )
    if id_res.is_err:
        return Result.fail(id_res.unwrap_err())
    return Result.ok((reason_res.unwrap(), id_res.unwrap()))


@dataclass(frozen=True)
class CreateObisCodeCommand:
    obis_code: str
    display_name: str
    plain_english_description: str
    category: ObisCategory
    unit: str
    reason: str
    unit_label: str = ""
    vendor_scope: str | None = None
    reading_kind: str | None = None
    tariff_tier: int | None = None
    applicable_profiles: tuple[str, ...] = ()
    is_diagnostic_sentinel: bool = False
    is_active: bool = True


@dataclass(frozen=True)
class UpdateObisCodeCommand:
    definition_id: str
    reason: str
    display_name: str | UnsetType = UNSET
    plain_english_description: str | UnsetType = UNSET
    category: ObisCategory | UnsetType = UNSET
    reading_kind: str | UnsetType | None = UNSET
    unit: str | UnsetType = UNSET
    unit_label: str | UnsetType = UNSET
    tariff_tier: int | UnsetType = UNSET
    applicable_profiles: tuple[str, ...] | UnsetType = UNSET
    is_diagnostic_sentinel: bool | UnsetType = UNSET
    is_active: bool | UnsetType = UNSET


@dataclass(frozen=True)
class DeleteObisCodeCommand:
    definition_id: str
    reason: str


class CreateObisCodeUseCase:
    """Create a custom OBIS register definition with NERC CIP operator audit."""

    def __init__(
        self,
        *,
        repo: ObisCatalogRepositoryPort,
        platform_ops_store: OperatorAuditLogAppenderPort,
        provider: ObisCatalogProviderPort | None = None,
        clock: Callable[[], datetime] = utc_now,
    ) -> None:
        self._repo = repo
        self._ops = platform_ops_store
        self._provider = provider
        self._clock = clock

    async def execute(
        self,
        command: CreateObisCodeCommand,
        *,
        operator: OperatorAuditActorPort,
    ) -> Result[ObisCodeDefinition, DomainError]:
        reason_res = validate_operator_reason(command.reason)
        if reason_res.is_err:
            return Result.fail(reason_res.unwrap_err())
        clean_reason = reason_res.unwrap()

        now = self._clock()
        created_res = ObisCodeDefinition.create(
            raw_obis_code=command.obis_code,
            display_name=command.display_name,
            plain_english_description=command.plain_english_description,
            category=command.category,
            unit=command.unit,
            unit_label=command.unit_label or command.unit,
            now_utc=now,
            actor=operator.subject,
            vendor_scope=command.vendor_scope,
            reading_kind=command.reading_kind,
            tariff_tier=command.tariff_tier,
            applicable_profiles=command.applicable_profiles,
            is_diagnostic_sentinel=command.is_diagnostic_sentinel,
            is_builtin=False,
            is_active=command.is_active,
        )
        if created_res.is_err:
            return Result.fail(created_res.unwrap_err())
        candidate = created_res.unwrap()

        existing = await self._repo.get_by_code(
            obis_code_canonical=candidate.obis_code_canonical,
            vendor_scope=candidate.vendor_scope,
        )
        if existing is not None:
            scope_desc = candidate.vendor_scope or STANDARD_VENDOR_SCOPE_LABEL
            return Result.fail(
                ConflictError(
                    code=ObisCatalogErrorCode.OBIS_CODE_ALREADY_EXISTS.value,
                    message=(
                        f"OBIS code '{candidate.obis_code_dotted}' already exists "
                        f"for scope '{scope_desc}'."
                    ),
                    remediation_hint=(
                        "Update the existing OBIS code definition or specify a distinct vendor_scope."
                    ),
                )
            )

        audit_res = await append_operator_audit(
            self._ops,
            operator=operator,
            action=EnergyAuditAction.OBIS_CODE_CREATE.value,
            resource_type=OBIS_AUDIT_RESOURCE_TYPE,
            resource_id=candidate.id,
            reason=clean_reason,
            now=now,
            metadata={
                "obis_code_canonical": candidate.obis_code_canonical,
                "obis_code_dotted": candidate.obis_code_dotted,
                "vendor_scope": candidate.vendor_scope or STANDARD_VENDOR_SCOPE_LABEL,
                "category": candidate.category.value,
            },
        )
        if audit_res.is_err:
            return Result.fail(audit_res.unwrap_err())

        saved_res = await self._repo.create(candidate)
        if saved_res.is_ok and self._provider is not None:
            self._provider.invalidate_cache()
        return saved_res


class UpdateObisCodeUseCase:
    """Apply partial updates (``seedwork.UNSET``) to an OBIS definition with operator audit."""

    def __init__(
        self,
        *,
        repo: ObisCatalogRepositoryPort,
        platform_ops_store: OperatorAuditLogAppenderPort,
        provider: ObisCatalogProviderPort | None = None,
        clock: Callable[[], datetime] = utc_now,
    ) -> None:
        self._repo = repo
        self._ops = platform_ops_store
        self._provider = provider
        self._clock = clock

    async def execute(
        self,
        command: UpdateObisCodeCommand,
        *,
        operator: OperatorAuditActorPort,
    ) -> Result[ObisCodeDefinition, DomainError]:
        validated = _validate_reason_and_id(command.reason, command.definition_id)
        if validated.is_err:
            return Result.fail(validated.unwrap_err())
        clean_reason, clean_id = validated.unwrap()

        existing = await self._repo.get_by_id(clean_id)
        if existing is None:
            return Result.fail(_not_found(clean_id))

        now = self._clock()
        updated_res = existing.with_updates(
            now_utc=now,
            actor=operator.subject,
            display_name=command.display_name,
            plain_english_description=command.plain_english_description,
            category=command.category,
            reading_kind=command.reading_kind,
            unit=command.unit,
            unit_label=command.unit_label,
            tariff_tier=command.tariff_tier,
            applicable_profiles=command.applicable_profiles,
            is_diagnostic_sentinel=command.is_diagnostic_sentinel,
            is_active=command.is_active,
        )
        if updated_res.is_err:
            return Result.fail(updated_res.unwrap_err())
        updated = updated_res.unwrap()

        audit_res = await append_operator_audit(
            self._ops,
            operator=operator,
            action=EnergyAuditAction.OBIS_CODE_UPDATE.value,
            resource_type=OBIS_AUDIT_RESOURCE_TYPE,
            resource_id=updated.id,
            reason=clean_reason,
            now=now,
            metadata={
                "obis_code_dotted": updated.obis_code_dotted,
                "vendor_scope": updated.vendor_scope or STANDARD_VENDOR_SCOPE_LABEL,
                "is_active": str(updated.is_active).lower(),
            },
        )
        if audit_res.is_err:
            return Result.fail(audit_res.unwrap_err())

        saved_res = await self._repo.update(updated)
        if saved_res.is_ok and self._provider is not None:
            self._provider.invalidate_cache()
        return saved_res


class DeleteObisCodeUseCase:
    """Hard-delete a custom OBIS definition (built-in definitions reject hard delete with 409)."""

    def __init__(
        self,
        *,
        repo: ObisCatalogRepositoryPort,
        platform_ops_store: OperatorAuditLogAppenderPort,
        provider: ObisCatalogProviderPort | None = None,
        clock: Callable[[], datetime] = utc_now,
    ) -> None:
        self._repo = repo
        self._ops = platform_ops_store
        self._provider = provider
        self._clock = clock

    async def execute(
        self,
        command: DeleteObisCodeCommand,
        *,
        operator: OperatorAuditActorPort,
    ) -> Result[bool, DomainError]:
        validated = _validate_reason_and_id(command.reason, command.definition_id)
        if validated.is_err:
            return Result.fail(validated.unwrap_err())
        clean_reason, clean_id = validated.unwrap()

        existing = await self._repo.get_by_id(clean_id)
        if existing is None:
            return Result.fail(_not_found(clean_id))
        if existing.is_builtin:
            return Result.fail(
                ConflictError(
                    code=ObisCatalogErrorCode.OBIS_BUILTIN_DELETE_FORBIDDEN.value,
                    message=(
                        f"Built-in OBIS code '{existing.obis_code_dotted}' cannot be hard-deleted."
                    ),
                    remediation_hint=(
                        "Set is_active=false via PUT /api/v1/obis-codes/{id} to disable a built-in code."
                    ),
                )
            )

        audit_res = await append_operator_audit(
            self._ops,
            operator=operator,
            action=EnergyAuditAction.OBIS_CODE_DELETE.value,
            resource_type=OBIS_AUDIT_RESOURCE_TYPE,
            resource_id=existing.id,
            reason=clean_reason,
            now=self._clock(),
            metadata={
                "obis_code_dotted": existing.obis_code_dotted,
                "vendor_scope": existing.vendor_scope or STANDARD_VENDOR_SCOPE_LABEL,
            },
        )
        if audit_res.is_err:
            return Result.fail(audit_res.unwrap_err())

        del_res = await self._repo.delete_custom(existing.id)
        if del_res.is_err:
            return Result.fail(del_res.unwrap_err())
        if not del_res.unwrap():
            return Result.fail(_not_found(existing.id, already_deleted=True))
        if self._provider is not None:
            self._provider.invalidate_cache()
        return Result.ok(True)


__all__ = [
    "OBIS_AUDIT_RESOURCE_TYPE",
    "CreateObisCodeCommand",
    "CreateObisCodeUseCase",
    "DeleteObisCodeCommand",
    "DeleteObisCodeUseCase",
    "UpdateObisCodeCommand",
    "UpdateObisCodeUseCase",
]
