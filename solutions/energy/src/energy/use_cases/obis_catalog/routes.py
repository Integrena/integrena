"""Pure HTTP FastAPI router for OBIS Code Catalog CRUD, live dual-format explain, and bulk import."""

from __future__ import annotations

from typing import Annotated

from fastapi import APIRouter, Depends, Query, Request

from authz import PlatformCapability
from energy.data.read_models.api_state import ENERGY_STATE_KEY, EnergyApiState
from energy.domain.models import (
    ObisCatalogErrorCode,
    ObisCatalogProviderPort,
    ObisCatalogRepositoryPort,
    ObisCategory,
)
from energy.use_cases.obis_catalog.commands import (
    OBIS_AUDIT_RESOURCE_TYPE,
    CreateObisCodeCommand,
    CreateObisCodeUseCase,
    DeleteObisCodeCommand,
    DeleteObisCodeUseCase,
    UpdateObisCodeCommand,
    UpdateObisCodeUseCase,
)
from energy.use_cases.obis_catalog.import_commands import (
    ImportExecutionMode,
    ImportObisCodeItem,
    ImportObisCodesCommand,
    ImportObisCodesUseCase,
)
from energy.use_cases.obis_catalog.queries import (
    ExplainObisCodeQuery,
    ExplainObisCodeUseCase,
    GetObisCodeQuery,
    GetObisCodeUseCase,
    ListObisCodesQuery,
    ListObisCodesUseCase,
)
from energy.use_cases.obis_catalog.schemas import (
    CreateObisCodeRequest,
    DeleteObisCodeResponse,
    ImportObisCodesRequest,
    ImportObisCodesResponse,
    ObisCodeListResponse,
    ObisCodeResponse,
    ObisExplanationResponse,
    UpdateObisCodeRequest,
    to_explanation_response,
    to_obis_response,
)
from http_api import (
    AuthenticatedOperator,
    RequireCapability,
    raise_http_for_domain_error,
    require_host_platform_ops_store,
    require_module_state,
    require_state_dependency,
)
from seedwork import UNSET, UnsetType, ValidationError

router = APIRouter(prefix="/api/v1/obis-codes", tags=["obis-codes"])

_VIEWER_DEP = Depends(
    RequireCapability(PlatformCapability.OPS_VIEWER, resource_type=OBIS_AUDIT_RESOURCE_TYPE)
)
_OPERATOR_DEP = Depends(
    RequireCapability(PlatformCapability.OPS_OPERATOR, resource_type=OBIS_AUDIT_RESOURCE_TYPE)
)
_VIEWER_ITEM_DEP = Depends(
    RequireCapability(
        PlatformCapability.OPS_VIEWER,
        resource_type=OBIS_AUDIT_RESOURCE_TYPE,
        resource_id_param="definition_id",
    )
)
_OPERATOR_ITEM_DEP = Depends(
    RequireCapability(
        PlatformCapability.OPS_OPERATOR,
        resource_type=OBIS_AUDIT_RESOURCE_TYPE,
        resource_id_param="definition_id",
    )
)
_ADMIN_ITEM_DEP = Depends(
    RequireCapability(
        PlatformCapability.OPS_REPLAY_ADMIN,
        resource_type=OBIS_AUDIT_RESOURCE_TYPE,
        resource_id_param="definition_id",
    )
)


def _get_repo(state: EnergyApiState) -> ObisCatalogRepositoryPort:
    return require_state_dependency(
        state.obis_catalog_repo,
        code=ObisCatalogErrorCode.OBIS_CATALOG_REPO_UNAVAILABLE.value,
        message="OBIS code catalog repository is not configured on this API instance.",
    )


def _get_provider(state: EnergyApiState) -> ObisCatalogProviderPort:
    return require_state_dependency(
        state.obis_catalog_provider,
        code=ObisCatalogErrorCode.OBIS_CATALOG_PROVIDER_UNAVAILABLE.value,
        message="OBIS code catalog provider is not configured on this API instance.",
    )


def _require_non_null_patch[T](
    fields: set[str],
    name: str,
    value: T | None,
) -> T | UnsetType:
    """Resolve a non-nullable partial update field, rejecting explicit JSON ``null`` with 422."""
    if name not in fields:
        return UNSET
    if value is None:
        raise_http_for_domain_error(
            ValidationError(
                code=ObisCatalogErrorCode.INVALID_OBIS_DEFINITION.value,
                message=f"Field '{name}' cannot be set to null.",
                remediation_hint=f"Omit '{name}' to leave it unchanged or provide a valid value.",
            )
        )
    return value


@router.get("", response_model=ObisCodeListResponse)
async def list_obis_codes(
    request: Request,
    _operator: Annotated[AuthenticatedOperator, _VIEWER_DEP],
    q: Annotated[str | None, Query(max_length=128)] = None,
    category: Annotated[ObisCategory | None, Query()] = None,
    vendor_scope: Annotated[str | None, Query(max_length=64)] = None,
    applicable_profile: Annotated[str | None, Query(max_length=64)] = None,
    active_only: Annotated[bool, Query()] = False,
    limit: Annotated[int, Query(ge=1, le=200)] = 50,
    offset: Annotated[int, Query(ge=0)] = 0,
) -> ObisCodeListResponse:
    state = require_module_state(request, ENERGY_STATE_KEY, EnergyApiState)
    repo = _get_repo(state)
    res = await ListObisCodesUseCase(repo=repo).execute(
        ListObisCodesQuery(
            query=q,
            category=category,
            vendor_scope=vendor_scope,
            applicable_profile=applicable_profile,
            active_only=active_only,
            limit=limit,
            offset=offset,
        )
    )
    if res.is_err:
        raise_http_for_domain_error(res.unwrap_err())
    page = res.unwrap()
    return ObisCodeListResponse(
        items=[to_obis_response(item) for item in page.items],
        total_count=page.total_count,
    )


@router.get("/explain", response_model=ObisExplanationResponse)
async def explain_obis_code(
    request: Request,
    _operator: Annotated[AuthenticatedOperator, _VIEWER_DEP],
    code: Annotated[str, Query(min_length=1, max_length=32)],
    vendor_scope: Annotated[str | None, Query(max_length=64)] = None,
) -> ObisExplanationResponse:
    state = require_module_state(request, ENERGY_STATE_KEY, EnergyApiState)
    provider = _get_provider(state)
    res = await ExplainObisCodeUseCase(provider=provider).execute(
        ExplainObisCodeQuery(raw_obis_code=code, vendor_scope=vendor_scope)
    )
    if res.is_err:
        raise_http_for_domain_error(res.unwrap_err())
    return to_explanation_response(res.unwrap())


@router.get("/{definition_id}", response_model=ObisCodeResponse)
async def get_obis_code(
    request: Request,
    definition_id: str,
    _operator: Annotated[AuthenticatedOperator, _VIEWER_ITEM_DEP],
) -> ObisCodeResponse:
    state = require_module_state(request, ENERGY_STATE_KEY, EnergyApiState)
    repo = _get_repo(state)
    res = await GetObisCodeUseCase(repo=repo).execute(GetObisCodeQuery(definition_id=definition_id))
    if res.is_err:
        raise_http_for_domain_error(res.unwrap_err())
    return to_obis_response(res.unwrap())


@router.post("", response_model=ObisCodeResponse, status_code=201)
async def create_obis_code(
    request: Request,
    body: CreateObisCodeRequest,
    operator: Annotated[AuthenticatedOperator, _OPERATOR_DEP],
) -> ObisCodeResponse:
    state = require_module_state(request, ENERGY_STATE_KEY, EnergyApiState)
    platform_ops_store = require_host_platform_ops_store(request)
    repo = _get_repo(state)
    res = await CreateObisCodeUseCase(
        repo=repo,
        platform_ops_store=platform_ops_store,
        provider=state.obis_catalog_provider,
    ).execute(
        CreateObisCodeCommand(
            obis_code=body.obis_code,
            display_name=body.display_name,
            plain_english_description=body.plain_english_description,
            category=body.category,
            unit=body.unit,
            unit_label=body.unit_label,
            vendor_scope=body.vendor_scope,
            reading_kind=body.reading_kind,
            tariff_tier=body.tariff_tier,
            applicable_profiles=tuple(body.applicable_profiles),
            is_diagnostic_sentinel=body.is_diagnostic_sentinel,
            is_active=body.is_active,
            reason=body.reason,
        ),
        operator=operator,
    )
    if res.is_err:
        raise_http_for_domain_error(res.unwrap_err())
    return to_obis_response(res.unwrap())


@router.put("/{definition_id}", response_model=ObisCodeResponse)
async def update_obis_code(
    request: Request,
    definition_id: str,
    body: UpdateObisCodeRequest,
    operator: Annotated[AuthenticatedOperator, _OPERATOR_ITEM_DEP],
) -> ObisCodeResponse:
    state = require_module_state(request, ENERGY_STATE_KEY, EnergyApiState)
    platform_ops_store = require_host_platform_ops_store(request)
    repo = _get_repo(state)
    fields = body.model_fields_set
    raw_profiles = _require_non_null_patch(fields, "applicable_profiles", body.applicable_profiles)
    profiles: tuple[str, ...] | UnsetType = (
        UNSET if isinstance(raw_profiles, UnsetType) else tuple(raw_profiles)
    )
    command = UpdateObisCodeCommand(
        definition_id=definition_id,
        reason=body.reason,
        display_name=_require_non_null_patch(fields, "display_name", body.display_name),
        plain_english_description=_require_non_null_patch(
            fields, "plain_english_description", body.plain_english_description
        ),
        category=_require_non_null_patch(fields, "category", body.category),
        reading_kind=body.reading_kind if "reading_kind" in fields else UNSET,
        unit=_require_non_null_patch(fields, "unit", body.unit),
        unit_label=_require_non_null_patch(fields, "unit_label", body.unit_label),
        tariff_tier=_require_non_null_patch(fields, "tariff_tier", body.tariff_tier),
        applicable_profiles=profiles,
        is_diagnostic_sentinel=_require_non_null_patch(
            fields, "is_diagnostic_sentinel", body.is_diagnostic_sentinel
        ),
        is_active=_require_non_null_patch(fields, "is_active", body.is_active),
    )
    res = await UpdateObisCodeUseCase(
        repo=repo,
        platform_ops_store=platform_ops_store,
        provider=state.obis_catalog_provider,
    ).execute(command, operator=operator)
    if res.is_err:
        raise_http_for_domain_error(res.unwrap_err())
    return to_obis_response(res.unwrap())


@router.delete("/{definition_id}", response_model=DeleteObisCodeResponse)
async def delete_obis_code(
    request: Request,
    definition_id: str,
    operator: Annotated[AuthenticatedOperator, _ADMIN_ITEM_DEP],
    reason: Annotated[str, Query(min_length=5, max_length=500)],
) -> DeleteObisCodeResponse:
    state = require_module_state(request, ENERGY_STATE_KEY, EnergyApiState)
    platform_ops_store = require_host_platform_ops_store(request)
    repo = _get_repo(state)
    res = await DeleteObisCodeUseCase(
        repo=repo,
        platform_ops_store=platform_ops_store,
        provider=state.obis_catalog_provider,
    ).execute(
        DeleteObisCodeCommand(definition_id=definition_id, reason=reason),
        operator=operator,
    )
    if res.is_err:
        raise_http_for_domain_error(res.unwrap_err())
    return DeleteObisCodeResponse(deleted=res.unwrap(), definition_id=definition_id.strip())


@router.post("/import", response_model=ImportObisCodesResponse)
async def import_obis_codes(
    request: Request,
    body: ImportObisCodesRequest,
    operator: Annotated[AuthenticatedOperator, _OPERATOR_DEP],
) -> ImportObisCodesResponse:
    state = require_module_state(request, ENERGY_STATE_KEY, EnergyApiState)
    platform_ops_store = require_host_platform_ops_store(request)
    repo = _get_repo(state)
    mode = ImportExecutionMode.DRY_RUN if body.dry_run else ImportExecutionMode.COMMIT
    res = await ImportObisCodesUseCase(
        repo=repo,
        platform_ops_store=platform_ops_store,
        provider=state.obis_catalog_provider,
    ).execute(
        ImportObisCodesCommand(
            reason=body.reason,
            items=tuple(
                ImportObisCodeItem(
                    obis_code=item.obis_code,
                    display_name=item.display_name,
                    plain_english_description=item.plain_english_description,
                    category=item.category,
                    unit=item.unit,
                    unit_label=item.unit_label,
                    vendor_scope=item.vendor_scope,
                    reading_kind=item.reading_kind,
                    tariff_tier=item.tariff_tier,
                    applicable_profiles=tuple(item.applicable_profiles),
                    is_diagnostic_sentinel=item.is_diagnostic_sentinel,
                    is_active=item.is_active,
                )
                for item in body.items
            ),
            csv_text=body.csv_text,
            mode=mode,
        ),
        operator=operator,
    )
    if res.is_err:
        raise_http_for_domain_error(res.unwrap_err())
    dto = res.unwrap()
    return ImportObisCodesResponse(
        dry_run=dto.dry_run,
        total_rows=dto.total_rows,
        created_count=dto.created_count,
        updated_count=dto.updated_count,
        preview=[to_obis_response(item) for item in dto.preview],
    )


__all__ = ["router"]
