"""FastAPI-free Pydantic payload parsing & JSON serializers for OBIS Code Catalog endpoints."""

from __future__ import annotations

from pydantic import BaseModel, Field, field_validator
from pydantic import ValidationError as PydanticValidationError

from energy.domain.models import (
    MAX_OBIS_IMPORT_ROWS,
    ObisCatalogErrorCode,
    ObisCategory,
    ObisCodeDefinition,
    ObisExplanation,
)
from seedwork import UNSET, DomainError, JsonDict, Result, UnsetType, ValidationError


class CreateObisCodePayload(BaseModel):
    obis_code: str = Field(..., min_length=1, max_length=32)
    display_name: str = Field(..., min_length=1, max_length=160)
    plain_english_description: str = Field(..., min_length=1, max_length=2000)
    category: ObisCategory
    unit: str = Field(..., min_length=1, max_length=32)
    unit_label: str = Field(default="", max_length=128)
    vendor_scope: str | None = Field(default=None, max_length=64)
    reading_kind: str | None = Field(default=None, max_length=64)
    tariff_tier: int | None = Field(default=None, ge=0, le=255)
    applicable_profiles: list[str] = Field(default_factory=list)
    is_diagnostic_sentinel: bool = False
    is_active: bool = True
    reason: str = Field(..., min_length=5, max_length=500)

    @field_validator("reason", mode="before")
    @classmethod
    def _strip_reason(cls, value: object) -> object:
        return value.strip() if isinstance(value, str) else value


class UpdateObisCodePayload(BaseModel):
    display_name: str | None = Field(default=None, min_length=1, max_length=160)
    plain_english_description: str | None = Field(default=None, min_length=1, max_length=2000)
    category: ObisCategory | None = None
    reading_kind: str | None = Field(default=None, max_length=64)
    unit: str | None = Field(default=None, min_length=1, max_length=32)
    unit_label: str | None = Field(default=None, max_length=128)
    tariff_tier: int | None = Field(default=None, ge=0, le=255)
    applicable_profiles: list[str] | None = None
    is_diagnostic_sentinel: bool | None = None
    is_active: bool | None = None
    reason: str = Field(..., min_length=5, max_length=500)

    @field_validator("reason", mode="before")
    @classmethod
    def _strip_reason(cls, value: object) -> object:
        return value.strip() if isinstance(value, str) else value


class ImportObisCodeItemPayload(BaseModel):
    obis_code: str = Field(..., min_length=1, max_length=32)
    display_name: str = Field(..., min_length=1, max_length=160)
    plain_english_description: str = Field(..., min_length=1, max_length=2000)
    category: str = Field(..., min_length=1, max_length=32)
    unit: str = Field(..., min_length=1, max_length=32)
    unit_label: str = Field(default="", max_length=128)
    vendor_scope: str | None = Field(default=None, max_length=64)
    reading_kind: str | None = Field(default=None, max_length=64)
    tariff_tier: int | None = Field(default=None, ge=0, le=255)
    applicable_profiles: list[str] = Field(default_factory=list)
    is_diagnostic_sentinel: bool = False
    is_active: bool = True


class ImportObisCodesPayload(BaseModel):
    items: list[ImportObisCodeItemPayload] = Field(
        default_factory=list, max_length=MAX_OBIS_IMPORT_ROWS
    )
    csv_text: str | None = Field(default=None, max_length=512_000)
    dry_run: bool = False
    reason: str = Field(..., min_length=5, max_length=500)

    @field_validator("reason", mode="before")
    @classmethod
    def _strip_reason(cls, value: object) -> object:
        return value.strip() if isinstance(value, str) else value


def parse_obis_model[ModelT: BaseModel](
    model_cls: type[ModelT], body: JsonDict | None
) -> Result[ModelT, DomainError]:
    if body is None:
        return Result.fail(
            ValidationError(
                code=ObisCatalogErrorCode.INVALID_OBIS_DEFINITION.value,
                message="Request body must be a JSON object.",
                remediation_hint="Send a valid JSON object payload.",
            )
        )
    try:
        return Result.ok(model_cls.model_validate(body))
    except PydanticValidationError as exc:
        return Result.fail(
            ValidationError(
                code=ObisCatalogErrorCode.INVALID_OBIS_DEFINITION.value,
                message=str(exc),
                remediation_hint="Verify OBIS catalog request fields and types.",
            )
        )


def obis_to_dict(definition: ObisCodeDefinition) -> JsonDict:
    return {
        "id": definition.id,
        "obis_code_canonical": definition.obis_code_canonical,
        "obis_code_dotted": definition.obis_code_dotted,
        "vendor_scope": definition.vendor_scope,
        "display_name": definition.display_name,
        "plain_english_description": definition.plain_english_description,
        "category": definition.category.value,
        "reading_kind": definition.reading_kind,
        "unit": definition.unit,
        "unit_label": definition.unit_label,
        "tariff_tier": definition.tariff_tier,
        "applicable_profiles": list(definition.applicable_profiles),
        "is_diagnostic_sentinel": definition.is_diagnostic_sentinel,
        "is_builtin": definition.is_builtin,
        "is_active": definition.is_active,
        "created_by": definition.created_by,
        "updated_by": definition.updated_by,
        "created_at_utc": definition.created_at_utc.isoformat(),
        "updated_at_utc": definition.updated_at_utc.isoformat(),
    }


def explanation_to_dict(explanation: ObisExplanation) -> JsonDict:
    return {
        "obis_code_canonical": explanation.obis_code_canonical,
        "obis_code_dotted": explanation.obis_code_dotted,
        "display_name": explanation.display_name,
        "plain_english_description": explanation.plain_english_description,
        "category": explanation.category.value,
        "reading_kind": explanation.reading_kind,
        "unit": explanation.unit,
        "unit_label": explanation.unit_label,
        "tariff_tier": explanation.tariff_tier,
        "applicable_profiles": list(explanation.applicable_profiles),
        "is_diagnostic_sentinel": explanation.is_diagnostic_sentinel,
        "vendor_scope": explanation.vendor_scope,
        "resolution_source": explanation.resolution_source.value,
    }


def patch_non_null[T](
    fields: set[str], name: str, value: T | None
) -> Result[T | UnsetType, DomainError]:
    if name not in fields:
        return Result.ok(UNSET)
    if value is None:
        return Result.fail(
            ValidationError(
                code=ObisCatalogErrorCode.INVALID_OBIS_DEFINITION.value,
                message=f"Field '{name}' cannot be set to null.",
                remediation_hint=f"Omit '{name}' to leave it unchanged or provide a valid value.",
            )
        )
    return Result.ok(value)


__all__ = [
    "CreateObisCodePayload",
    "ImportObisCodeItemPayload",
    "ImportObisCodesPayload",
    "UpdateObisCodePayload",
    "explanation_to_dict",
    "obis_to_dict",
    "parse_obis_model",
    "patch_non_null",
]
