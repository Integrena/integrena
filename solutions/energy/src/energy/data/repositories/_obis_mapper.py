"""Explicit ORM <-> domain mappers for ObisCodeDefinitionRecord."""

from __future__ import annotations

from energy.data.tables import ObisCodeDefinitionRecord
from energy.domain.models import ObisCategory, ObisCodeDefinition


def obis_definition_to_domain(record: ObisCodeDefinitionRecord) -> ObisCodeDefinition:
    """Convert an ORM ``ObisCodeDefinitionRecord`` row into a frozen domain entity."""
    raw_profiles = record.applicable_profiles or []
    return ObisCodeDefinition(
        id=record.id,
        obis_code_canonical=record.obis_code_canonical,
        obis_code_dotted=record.obis_code_dotted,
        vendor_scope=record.vendor_scope,
        display_name=record.display_name,
        plain_english_description=record.plain_english_description,
        category=ObisCategory(record.category),
        reading_kind=record.reading_kind,
        unit=record.unit,
        unit_label=record.unit_label,
        tariff_tier=record.tariff_tier,
        applicable_profiles=tuple(str(item) for item in raw_profiles),
        is_diagnostic_sentinel=record.is_diagnostic_sentinel,
        is_builtin=record.is_builtin,
        is_active=record.is_active,
        created_by=record.created_by,
        updated_by=record.updated_by,
        created_at_utc=record.created_at_utc,
        updated_at_utc=record.updated_at_utc,
    )


def obis_definition_values(item: ObisCodeDefinition) -> dict[str, object]:
    """Serialize a domain ``ObisCodeDefinition`` into column values for insert/upsert."""
    return {
        "id": item.id,
        "obis_code_canonical": item.obis_code_canonical,
        "obis_code_dotted": item.obis_code_dotted,
        "vendor_scope": item.vendor_scope,
        "display_name": item.display_name,
        "plain_english_description": item.plain_english_description,
        "category": item.category.value,
        "reading_kind": item.reading_kind,
        "unit": item.unit,
        "unit_label": item.unit_label,
        "tariff_tier": item.tariff_tier,
        "applicable_profiles": list(item.applicable_profiles),
        "is_diagnostic_sentinel": item.is_diagnostic_sentinel,
        "is_builtin": item.is_builtin,
        "is_active": item.is_active,
        "created_by": item.created_by,
        "updated_by": item.updated_by,
        "created_at_utc": item.created_at_utc,
        "updated_at_utc": item.updated_at_utc,
    }


def obis_definition_to_record(definition: ObisCodeDefinition) -> ObisCodeDefinitionRecord:
    """Convert a domain ``ObisCodeDefinition`` into a new ORM row."""
    return ObisCodeDefinitionRecord(**obis_definition_values(definition))


__all__ = [
    "obis_definition_to_domain",
    "obis_definition_to_record",
    "obis_definition_values",
]
