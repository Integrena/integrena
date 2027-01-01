"""SAP IS-U live billing status, overrides, stats, and canonical entity CRUD routes."""

from __future__ import annotations

from datetime import UTC, datetime

from fastapi import FastAPI, Header, Request
from fastapi.responses import JSONResponse, Response

from gridtwin.domain.assets import BillingAccountState
from gridtwin.systems.cis.sap_isu.state import (
    CisBillingStatusOverride,
    CisBillingStatusRequestRecord,
    SapIsuSimulatorState,
)
from gridtwin.systems.common.entity_crud_routes import mount_entity_crud_routes
from gridtwin.systems.common.http_parsing import (
    evaluate_rest_chaos_response,
    parse_json_object,
)
from gridtwin.world import WorldRuntime
from seedwork import JsonDict


def attach_sap_billing_and_crud_routes(
    app: FastAPI,
    *,
    state: SapIsuSimulatorState,
    world: WorldRuntime | None,
) -> None:
    """Attach billing-status lookup, override config, twin stats, and entity CRUD routes."""

    @app.post("/accounts/billing-status")
    async def lookup_billing_status(
        request: Request,
        x_correlation_id: str = Header(default="", alias="X-Correlation-Id"),
    ) -> Response:
        auth_err = state.oauth.check_request(request)
        if auth_err is not None:
            return auth_err
        fault = evaluate_rest_chaos_response(state.chaos, vendor_label="sap_isu".upper())
        if fault is not None:
            return fault

        body_res = await parse_json_object(request)
        if body_res.is_err:
            return body_res.unwrap_err()
        body = body_res.unwrap()

        raw_accounts = body.get("account_numbers")
        if not isinstance(raw_accounts, list) or not all(
            isinstance(item, str) for item in raw_accounts
        ):
            return JSONResponse(
                status_code=400,
                content={
                    "error": "INVALID_ACCOUNT_NUMBERS",
                    "message": "Field 'account_numbers' must be a list of account strings.",
                },
            )
        cleaned_accounts = tuple(
            dict.fromkeys(
                item.strip() for item in raw_accounts if isinstance(item, str) and item.strip()
            )
        )
        state.billing_status_requests.append(
            CisBillingStatusRequestRecord(
                account_numbers=cleaned_accounts,
                correlation_id=x_correlation_id.strip(),
                requested_at_utc=datetime.now(UTC),
            )
        )

        results: list[JsonDict] = []
        for acct in cleaned_accounts:
            override = state.get_billing_override(acct)
            if override is not None:
                results.append(
                    {
                        "account_number": acct,
                        "is_paid_in_full": override.is_paid_in_full,
                        "is_life_support": override.is_life_support,
                        "is_critical_infrastructure": override.is_critical_infrastructure,
                        "has_active_dispute_or_payment_plan": (
                            override.has_active_dispute_or_payment_plan
                        ),
                    }
                )
            elif (
                world is not None
                and (world_acct := world.causality.get_billing_account(acct)) is not None
            ):
                results.append(
                    {
                        "account_number": acct,
                        "is_paid_in_full": world_acct.is_paid_in_full,
                        "is_life_support": world_acct.is_life_support,
                        "is_critical_infrastructure": world_acct.is_critical_infrastructure,
                        "has_active_dispute_or_payment_plan": (
                            world_acct.has_active_dispute_or_payment_plan
                        ),
                    }
                )
            else:
                results.append(
                    {
                        "account_number": acct,
                        "is_paid_in_full": False,
                        "is_life_support": False,
                        "is_critical_infrastructure": False,
                        "has_active_dispute_or_payment_plan": False,
                    }
                )
        return JSONResponse(status_code=200, content={"accounts": results})

    @app.post("/twin/billing-overrides")
    async def configure_billing_overrides(request: Request) -> Response:
        body_res = await parse_json_object(request)
        if body_res.is_err:
            return body_res.unwrap_err()
        body = body_res.unwrap()
        raw_list = body.get("overrides")
        if not isinstance(raw_list, list):
            return JSONResponse(
                status_code=400,
                content={
                    "error": "INVALID_OVERRIDES",
                    "message": "Field 'overrides' must be a list of account override objects.",
                },
            )
        parsed_overrides: list[CisBillingStatusOverride] = []
        for idx, item in enumerate(raw_list):
            if not isinstance(item, dict):
                return JSONResponse(
                    status_code=400,
                    content={
                        "error": "INVALID_OVERRIDES",
                        "message": f"overrides[{idx}] must be an object.",
                    },
                )
            raw_acct = item.get("account_number")
            if not isinstance(raw_acct, str) or not raw_acct.strip():
                return JSONResponse(
                    status_code=400,
                    content={
                        "error": "INVALID_ACCOUNT_NUMBER",
                        "message": f"overrides[{idx}].account_number must be a non-empty string.",
                    },
                )
            bool_vals: dict[str, bool] = {}
            for bool_key in (
                "is_paid_in_full",
                "is_life_support",
                "is_critical_infrastructure",
                "has_active_dispute_or_payment_plan",
            ):
                raw_val = item.get(bool_key, False)
                if not isinstance(raw_val, bool):
                    return JSONResponse(
                        status_code=400,
                        content={
                            "error": "INVALID_OVERRIDE_BOOLEAN",
                            "message": f"Field '{bool_key}' for account '{raw_acct}' must be a boolean.",
                        },
                    )
                bool_vals[bool_key] = raw_val
            parsed_overrides.append(
                CisBillingStatusOverride(
                    account_number=raw_acct.strip(),
                    is_paid_in_full=bool_vals["is_paid_in_full"],
                    is_life_support=bool_vals["is_life_support"],
                    is_critical_infrastructure=bool_vals["is_critical_infrastructure"],
                    has_active_dispute_or_payment_plan=bool_vals[
                        "has_active_dispute_or_payment_plan"
                    ],
                )
            )
        for ov in parsed_overrides:
            state.set_billing_override(ov)
            if world is not None:
                world.causality.set_billing_account(
                    BillingAccountState(
                        account_number=ov.account_number,
                        arrears_usd=0.0 if ov.is_paid_in_full else 120.0,
                        is_paid_in_full=ov.is_paid_in_full,
                        is_life_support=ov.is_life_support,
                        is_critical_infrastructure=ov.is_critical_infrastructure,
                        has_active_dispute_or_payment_plan=ov.has_active_dispute_or_payment_plan,
                    )
                )
        return JSONResponse(status_code=200, content={"applied": len(parsed_overrides)})

    @app.get("/twin/stats")
    async def stats() -> JSONResponse:
        return JSONResponse(
            status_code=200,
            content={
                "component": "cis_sap_isu",
                "odata_requests": state.sap_requests_log.total_count,
                "billing_status_requests": state.billing_status_requests.total_count,
                "duplicate_delivery_attempts": state.duplicate_delivery_attempts,
                "oauth_tokens_issued": state.oauth.issued_count,
                "oauth_expired_401s": state.oauth.expired_401_count,
                "chaos": state.chaos.snapshot_counts(),
            },
        )

    for attr, path, prefix in (
        ("consumer_crud_store", "/api/v1/consumers", "SAP-BP"),
        ("meter_crud_store", "/api/v1/meters", "SAP-MTR"),
        ("service_order_crud_store", "/api/v1/service-orders", "SAP-SO"),
        ("work_order_crud_store", "/api/v1/work-orders", "SAP-WO"),
        ("premise_crud_store", "/api/v1/premises", "SAP-PRM"),
        ("service_point_crud_store", "/api/v1/service-points", "SAP-SP"),
    ):
        setattr(
            app.state,
            attr,
            mount_entity_crud_routes(app, app_slug="sap_isu", base_path=path, id_prefix=prefix),
        )
