"""FastAPI-free declarative HTTP endpoint handlers for OBIS Code Catalog CRUD & Import."""

from __future__ import annotations

from audit import (
    OperatorAuditActorPort,
    OperatorAuditLogAppenderPort,
    validate_operator_reason,
)
from energy.data.api_state import EnergyApiState
from energy.data.obis_catalog._payloads import (
    CreateObisCodePayload,
    ImportObisCodesPayload,
    UpdateObisCodePayload,
    explanation_to_dict,
    obis_to_dict,
    parse_obis_model,
    patch_non_null,
)
from energy.data.obis_catalog.commands import (
    CreateObisCodeCommand,
    CreateObisCodeUseCase,
    DeleteObisCodeCommand,
    DeleteObisCodeUseCase,
    UpdateObisCodeCommand,
    UpdateObisCodeUseCase,
)
from energy.data.obis_catalog.import_commands import (
    ImportExecutionMode,
    ImportObisCodeItem,
    ImportObisCodesCommand,
    ImportObisCodesUseCase,
)
from energy.data.obis_catalog.queries import (
    ExplainObisCodeQuery,
    ExplainObisCodeUseCase,
    GetObisCodeQuery,
    GetObisCodeUseCase,
    ListObisCodesQuery,
    ListObisCodesUseCase,
)
from energy.domain.models import (
    ObisCatalogErrorCode,
    ObisCatalogProviderPort,
    ObisCatalogRepositoryPort,
    ObisCategory,
)
from runtime import (
    ApiEndpointRequest,
    ApiEndpointResponse,
    ApiEndpointResult,
    parse_query_bool,
    parse_query_enum,
    parse_query_int,
    parse_query_str,
)
from seedwork import UNSET, AuthenticationError, DomainError, Result, TransientError, UnsetType


def _require_repo(
    req: ApiEndpointRequest,
) -> Result[tuple[EnergyApiState, ObisCatalogRepositoryPort], DomainError]:
    if (
        not isinstance(req.module_state, EnergyApiState)
        or req.module_state.obis_catalog_repo is None
    ):
        return Result.fail(
            TransientError(
                code=ObisCatalogErrorCode.OBIS_CATALOG_REPO_UNAVAILABLE.value,
                message="OBIS code catalog repository is not configured on this API instance.",
                remediation_hint="Verify PostgreSQL initialization on API startup.",
            )
        )
    return Result.ok((req.module_state, req.module_state.obis_catalog_repo))


def _require_provider(req: ApiEndpointRequest) -> Result[ObisCatalogProviderPort, DomainError]:
    if (
        not isinstance(req.module_state, EnergyApiState)
        or req.module_state.obis_catalog_provider is None
    ):
        return Result.fail(
            TransientError(
                code=ObisCatalogErrorCode.OBIS_CATALOG_PROVIDER_UNAVAILABLE.value,
                message="OBIS code catalog provider is not configured on this API instance.",
                remediation_hint="Verify OBIS catalog provider initialization on API startup.",
            )
        )
    return Result.ok(req.module_state.obis_catalog_provider)


def _require_write_context(
    req: ApiEndpointRequest,
) -> Result[
    tuple[
        EnergyApiState,
        ObisCatalogRepositoryPort,
        OperatorAuditLogAppenderPort,
        OperatorAuditActorPort,
    ],
    DomainError,
]:
    repo_res = _require_repo(req)
    if repo_res.is_err:
        return Result.fail(repo_res.unwrap_err())
    state, repo = repo_res.unwrap()
    if not isinstance(req.platform_ops_store, OperatorAuditLogAppenderPort):
        return Result.fail(
            TransientError(
                code="PLATFORM_OPS_STORE_UNAVAILABLE",
                message="Platform operational store is not configured on this API instance.",
                remediation_hint="Verify PostgreSQL initialization on API startup.",
            )
        )
    if not isinstance(req.operator, OperatorAuditActorPort):
        return Result.fail(
            AuthenticationError(
                code="AUTHENTICATION_REQUIRED",
                message="Authenticated operator identity is required to modify OBIS definitions.",
                remediation_hint="Authenticate with a valid operator token before retrying.",
            )
        )
    return Result.ok((state, repo, req.platform_ops_store, req.operator))


async def list_obis_codes(req: ApiEndpointRequest) -> ApiEndpointResult:
    repo_res = _require_repo(req)
    if repo_res.is_err:
        return Result.fail(repo_res.unwrap_err())
    _, repo = repo_res.unwrap()
    qp = req.query_params
    q_res = parse_query_str(qp, "q", max_length=128)
    cat_res = parse_query_enum(qp, "category", ObisCategory)
    scope_res = parse_query_str(qp, "vendor_scope", max_length=64)
    prof_res = parse_query_str(qp, "applicable_profile", max_length=64)
    active_res = parse_query_bool(qp, "active_only", default=False)
    limit_res = parse_query_int(qp, "limit", default=50, ge=1, le=200)
    offset_res = parse_query_int(qp, "offset", default=0, ge=0)
    for chk in (q_res, cat_res, scope_res, prof_res, active_res, limit_res, offset_res):
        if chk.is_err:
            return Result.fail(chk.unwrap_err())
    res = await ListObisCodesUseCase(repo=repo).execute(
        ListObisCodesQuery(
            query=q_res.unwrap(),
            category=cat_res.unwrap(),
            vendor_scope=scope_res.unwrap(),
            applicable_profile=prof_res.unwrap(),
            active_only=bool(active_res.unwrap()),
            limit=limit_res.unwrap(),
            offset=offset_res.unwrap(),
        )
    )
    if res.is_err:
        return Result.fail(res.unwrap_err())
    page = res.unwrap()
    return Result.ok(
        ApiEndpointResponse(
            status_code=200,
            body={"items": [obis_to_dict(i) for i in page.items], "total_count": page.total_count},
        )
    )


async def explain_obis_code(req: ApiEndpointRequest) -> ApiEndpointResult:
    prov_res = _require_provider(req)
    if prov_res.is_err:
        return Result.fail(prov_res.unwrap_err())
    code_res = parse_query_str(req.query_params, "code", max_length=32, required=True)
    scope_res = parse_query_str(req.query_params, "vendor_scope", max_length=64)
    if code_res.is_err:
        return Result.fail(code_res.unwrap_err())
    if scope_res.is_err:
        return Result.fail(scope_res.unwrap_err())
    res = await ExplainObisCodeUseCase(provider=prov_res.unwrap()).execute(
        ExplainObisCodeQuery(raw_obis_code=code_res.unwrap() or "", vendor_scope=scope_res.unwrap())
    )
    if res.is_err:
        return Result.fail(res.unwrap_err())
    return Result.ok(ApiEndpointResponse(status_code=200, body=explanation_to_dict(res.unwrap())))


async def get_obis_code(req: ApiEndpointRequest) -> ApiEndpointResult:
    repo_res = _require_repo(req)
    if repo_res.is_err:
        return Result.fail(repo_res.unwrap_err())
    _, repo = repo_res.unwrap()
    res = await GetObisCodeUseCase(repo=repo).execute(
        GetObisCodeQuery(definition_id=req.path_params.get("definition_id", ""))
    )
    if res.is_err:
        return Result.fail(res.unwrap_err())
    return Result.ok(ApiEndpointResponse(status_code=200, body=obis_to_dict(res.unwrap())))


async def create_obis_code(req: ApiEndpointRequest) -> ApiEndpointResult:
    ctx_res = _require_write_context(req)
    if ctx_res.is_err:
        return Result.fail(ctx_res.unwrap_err())
    state, repo, platform_ops_store, operator = ctx_res.unwrap()
    body_res = parse_obis_model(CreateObisCodePayload, req.body_json)
    if body_res.is_err:
        return Result.fail(body_res.unwrap_err())
    body = body_res.unwrap()
    res = await CreateObisCodeUseCase(
        repo=repo, platform_ops_store=platform_ops_store, provider=state.obis_catalog_provider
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
        return Result.fail(res.unwrap_err())
    return Result.ok(ApiEndpointResponse(status_code=201, body=obis_to_dict(res.unwrap())))


async def update_obis_code(req: ApiEndpointRequest) -> ApiEndpointResult:
    ctx_res = _require_write_context(req)
    if ctx_res.is_err:
        return Result.fail(ctx_res.unwrap_err())
    state, repo, platform_ops_store, operator = ctx_res.unwrap()
    body_res = parse_obis_model(UpdateObisCodePayload, req.body_json)
    if body_res.is_err:
        return Result.fail(body_res.unwrap_err())
    body = body_res.unwrap()
    fields = body.model_fields_set
    dn = patch_non_null(fields, "display_name", body.display_name)
    desc = patch_non_null(fields, "plain_english_description", body.plain_english_description)
    cat = patch_non_null(fields, "category", body.category)
    unit = patch_non_null(fields, "unit", body.unit)
    ulbl = patch_non_null(fields, "unit_label", body.unit_label)
    tier = patch_non_null(fields, "tariff_tier", body.tariff_tier)
    profs = patch_non_null(fields, "applicable_profiles", body.applicable_profiles)
    sent = patch_non_null(fields, "is_diagnostic_sentinel", body.is_diagnostic_sentinel)
    act = patch_non_null(fields, "is_active", body.is_active)
    for chk in (dn, desc, cat, unit, ulbl, tier, profs, sent, act):
        if chk.is_err:
            return Result.fail(chk.unwrap_err())
    raw_profiles = profs.unwrap()
    profiles: tuple[str, ...] | UnsetType = (
        UNSET if isinstance(raw_profiles, UnsetType) else tuple(raw_profiles)
    )
    res = await UpdateObisCodeUseCase(
        repo=repo, platform_ops_store=platform_ops_store, provider=state.obis_catalog_provider
    ).execute(
        UpdateObisCodeCommand(
            definition_id=req.path_params.get("definition_id", ""),
            reason=body.reason,
            display_name=dn.unwrap(),
            plain_english_description=desc.unwrap(),
            category=cat.unwrap(),
            reading_kind=body.reading_kind if "reading_kind" in fields else UNSET,
            unit=unit.unwrap(),
            unit_label=ulbl.unwrap(),
            tariff_tier=tier.unwrap(),
            applicable_profiles=profiles,
            is_diagnostic_sentinel=sent.unwrap(),
            is_active=act.unwrap(),
        ),
        operator=operator,
    )
    if res.is_err:
        return Result.fail(res.unwrap_err())
    return Result.ok(ApiEndpointResponse(status_code=200, body=obis_to_dict(res.unwrap())))


async def delete_obis_code(req: ApiEndpointRequest) -> ApiEndpointResult:
    ctx_res = _require_write_context(req)
    if ctx_res.is_err:
        return Result.fail(ctx_res.unwrap_err())
    state, repo, platform_ops_store, operator = ctx_res.unwrap()
    reason_res = parse_query_str(req.query_params, "reason", max_length=500, required=True)
    if reason_res.is_err:
        return Result.fail(reason_res.unwrap_err())
    validated_reason = validate_operator_reason(reason_res.unwrap() or "")
    if validated_reason.is_err:
        return Result.fail(validated_reason.unwrap_err())
    reason = validated_reason.unwrap()
    definition_id = req.path_params.get("definition_id", "")
    res = await DeleteObisCodeUseCase(
        repo=repo, platform_ops_store=platform_ops_store, provider=state.obis_catalog_provider
    ).execute(DeleteObisCodeCommand(definition_id=definition_id, reason=reason), operator=operator)
    if res.is_err:
        return Result.fail(res.unwrap_err())
    return Result.ok(
        ApiEndpointResponse(
            status_code=200, body={"deleted": res.unwrap(), "definition_id": definition_id.strip()}
        )
    )


async def import_obis_codes(req: ApiEndpointRequest) -> ApiEndpointResult:
    ctx_res = _require_write_context(req)
    if ctx_res.is_err:
        return Result.fail(ctx_res.unwrap_err())
    state, repo, platform_ops_store, operator = ctx_res.unwrap()
    body_res = parse_obis_model(ImportObisCodesPayload, req.body_json)
    if body_res.is_err:
        return Result.fail(body_res.unwrap_err())
    body = body_res.unwrap()
    mode = ImportExecutionMode.DRY_RUN if body.dry_run else ImportExecutionMode.COMMIT
    res = await ImportObisCodesUseCase(
        repo=repo, platform_ops_store=platform_ops_store, provider=state.obis_catalog_provider
    ).execute(
        ImportObisCodesCommand(
            reason=body.reason,
            items=tuple(
                ImportObisCodeItem(
                    obis_code=i.obis_code,
                    display_name=i.display_name,
                    plain_english_description=i.plain_english_description,
                    category=i.category,
                    unit=i.unit,
                    unit_label=i.unit_label,
                    vendor_scope=i.vendor_scope,
                    reading_kind=i.reading_kind,
                    tariff_tier=i.tariff_tier,
                    applicable_profiles=tuple(i.applicable_profiles),
                    is_diagnostic_sentinel=i.is_diagnostic_sentinel,
                    is_active=i.is_active,
                )
                for i in body.items
            ),
            csv_text=body.csv_text,
            mode=mode,
        ),
        operator=operator,
    )
    if res.is_err:
        return Result.fail(res.unwrap_err())
    dto = res.unwrap()
    return Result.ok(
        ApiEndpointResponse(
            status_code=200,
            body={
                "dry_run": dto.dry_run,
                "total_rows": dto.total_rows,
                "created_count": dto.created_count,
                "updated_count": dto.updated_count,
                "preview": [obis_to_dict(i) for i in dto.preview],
            },
        )
    )


__all__ = [
    "create_obis_code",
    "delete_obis_code",
    "explain_obis_code",
    "get_obis_code",
    "import_obis_codes",
    "list_obis_codes",
    "update_obis_code",
]
