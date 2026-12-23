"""Self-contained UseCaseSlice declaration for the OBIS Code Catalog vertical slice."""

from __future__ import annotations

from energy.domain.entity_specs_obis import OBIS_CODES_SPEC
from runtime import CallableRef, UseCaseSlice

OBIS_CATALOG_SLICE = UseCaseSlice(
    name="obis_catalog",
    api_routers=(CallableRef("energy.use_cases.obis_catalog.routes", "router"),),
    entity_table_specs=(OBIS_CODES_SPEC,),
)

__all__ = ["OBIS_CATALOG_SLICE"]
