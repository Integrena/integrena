"""Pydantic HTTP request/response DTOs for the OBIS Code Catalog REST API."""

from __future__ import annotations

from datetime import datetime

from pydantic import BaseModel, Field, field_validator

from energy.domain.models import (
    MAX_OBIS_IMPORT_ROWS,
    ObisCategory,
    ObisCodeDefinition,
    ObisExplanation,
)


class ObisCodeResponse(BaseModel):
    id: str
    obis_code_canonical: str
    obis_code_dotted: str
    vendor_scope: str | None = None
    display_name: str
    plain_english_description: str
    category: str
    reading_kind: str | None = None
    unit: str
    unit_label: str
    tariff_tier: int
    applicable_profiles: list[str]
    is_diagnostic_sentinel: bool
    is_builtin: bool
    is_active: bool
    created_by: str
    updated_by: str
    created_at_utc: datetime
    updated_at_utc: datetime


class ObisCodeListResponse(BaseModel):
    items: list[ObisCodeResponse]
    total_count: int


class ObisExplanationResponse(BaseModel):
    obis_code_canonical: str
    obis_code_dotted: str
    display_name: str
    plain_english_description: str
    category: str
    reading_kind: str | None = None
    unit: str
    unit_label: str
    tariff_tier: int
    applicable_profiles: list[str]
    is_diagnostic_sentinel: bool
    vendor_scope: str | None = None
    resolution_source: str


class CreateObisCodeRequest(BaseModel):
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


class UpdateObisCodeRequest(BaseModel):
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


class DeleteObisCodeResponse(BaseModel):
    deleted: bool
    definition_id: str


class ImportObisCodeItemRequest(BaseModel):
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


class ImportObisCodesRequest(BaseModel):
    items: list[ImportObisCodeItemRequest] = Field(
        default_factory=list, max_length=MAX_OBIS_IMPORT_ROWS
    )
    csv_text: str | None = Field(default=None, max_length=512_000)
    dry_run: bool = False
    reason: str = Field(..., min_length=5, max_length=500)

    @field_validator("reason", mode="before")
    @classmethod
    def _strip_reason(cls, value: object) -> object:
        return value.strip() if isinstance(value, str) else value


class ImportObisCodesResponse(BaseModel):
    dry_run: bool
    total_rows: int
    created_count: int
    updated_count: int
    preview: list[ObisCodeResponse]


def to_obis_response(definition: ObisCodeDefinition) -> ObisCodeResponse:
    return ObisCodeResponse(
        id=definition.id,
        obis_code_canonical=definition.obis_code_canonical,
        obis_code_dotted=definition.obis_code_dotted,
        vendor_scope=definition.vendor_scope,
        display_name=definition.display_name,
        plain_english_description=definition.plain_english_description,
        category=definition.category.value,
        reading_kind=definition.reading_kind,
        unit=definition.unit,
        unit_label=definition.unit_label,
        tariff_tier=definition.tariff_tier,
        applicable_profiles=list(definition.applicable_profiles),
        is_diagnostic_sentinel=definition.is_diagnostic_sentinel,
        is_builtin=definition.is_builtin,
        is_active=definition.is_active,
        created_by=definition.created_by,
        updated_by=definition.updated_by,
        created_at_utc=definition.created_at_utc,
        updated_at_utc=definition.updated_at_utc,
    )


def to_explanation_response(explanation: ObisExplanation) -> ObisExplanationResponse:
    return ObisExplanationResponse(
        obis_code_canonical=explanation.obis_code_canonical,
        obis_code_dotted=explanation.obis_code_dotted,
        display_name=explanation.display_name,
        plain_english_description=explanation.plain_english_description,
        category=explanation.category.value,
        reading_kind=explanation.reading_kind,
        unit=explanation.unit,
        unit_label=explanation.unit_label,
        tariff_tier=explanation.tariff_tier,
        applicable_profiles=list(explanation.applicable_profiles),
        is_diagnostic_sentinel=explanation.is_diagnostic_sentinel,
        vendor_scope=explanation.vendor_scope,
        resolution_source=explanation.resolution_source.value,
    )


__all__ = [
    "CreateObisCodeRequest",
    "DeleteObisCodeResponse",
    "ImportObisCodeItemRequest",
    "ImportObisCodesRequest",
    "ImportObisCodesResponse",
    "ObisCodeListResponse",
    "ObisCodeResponse",
    "ObisExplanationResponse",
    "UpdateObisCodeRequest",
    "to_explanation_response",
    "to_obis_response",
]
