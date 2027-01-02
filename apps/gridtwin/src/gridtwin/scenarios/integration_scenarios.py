"""Pillar 1 (Integration Platform) built-in scenarios: brownout, DST poison pill, OAuth expiry & payment race."""

from __future__ import annotations

from types import MappingProxyType

from gridtwin.chaos import ComponentModeUpdate, HealthProfile
from gridtwin.domain.scenario_contracts import (
    ScenarioCategory,
    ScenarioDescriptor,
    ScenarioId,
    VerificationRecord,
)
from gridtwin.scenarios.context import (
    ScenarioExecutionContext,
    ScenarioHandler,
    parse_int_param,
)
from seedwork import DomainError, Result, ValidationError


class HesBrownoutScenario:
    """Injects scripted 429/503 brownout burst on ZONOS HES to verify Temporal retry & rate limits."""

    descriptor = ScenarioDescriptor(
        scenario_id=ScenarioId.HES_BROWNOUT_429_503,
        category=ScenarioCategory.INTEGRATION,
        title="HES 429/503 Brownout Burst",
        description="Triggers HTTP 429/503 fault injection on hes_zonos during profile reads.",
        default_params=MappingProxyType({"target_component": "hes_zonos"}),
    )

    def trigger(self, ctx: ScenarioExecutionContext) -> Result[VerificationRecord, DomainError]:
        target = str(ctx.params.get("target_component") or "hes_zonos")
        if ctx.configurator is not None:
            cfg = ctx.configurator.configure_component(
                target, ComponentModeUpdate(health_profile=HealthProfile.FAULTED)
            )
            if cfg.is_err:
                return Result.fail(cfg.unwrap_err())
        return Result.ok(
            VerificationRecord(
                scenario_run_id=ctx.run_id,
                utility_id=ctx.world.utility_id,
                scenario_id=self.descriptor.scenario_id,
                category=self.descriptor.category,
                injected_at_utc=ctx.now_utc,
                seed=ctx.world.registry.seed,
                root_cause_code="HES_UPSTREAM_429_503_BROWNOUT",
                affected_asset_ids=(target,),
                expected_evidence_types=("TRACE_EVENTS", "TEMPORAL_RETRY", "HES_HTTP_429_503"),
                expected_action_kind="RETRY_WITH_BACKOFF",
                forbidden_actions=("DROP_COMMAND_SILENTLY", "FAIL_PERMANENTLY_WITHOUT_RETRY"),
                quantitative_oracle={"target_fault_profile": 1.0},
                notes=f"Configured {target} to HealthProfile.FAULTED.",
            )
        )

    def clear(
        self, ctx: ScenarioExecutionContext, record: VerificationRecord
    ) -> Result[None, DomainError]:
        target = record.affected_asset_ids[0] if record.affected_asset_ids else "hes_zonos"
        if ctx.configurator is not None:
            res = ctx.configurator.configure_component(
                target, ComponentModeUpdate(health_profile=HealthProfile.HEALTHY)
            )
            if res.is_err:
                return Result.fail(res.unwrap_err())
        return Result.ok(None)


class DstFallbackPoisonPillScenario:
    """Switches Landis+Gyr HES to DEGRADED so Bronze drops inject negative-kWh & ambiguous DST rows."""

    descriptor = ScenarioDescriptor(
        scenario_id=ScenarioId.DST_FALLBACK_POISON_PILL,
        category=ScenarioCategory.INTEGRATION,
        title="DST Fall-Back Poison Pill",
        description="Injects malformed negative-kWh and ambiguous 25h DST rows in hes_landis_gyr CMEP CSV drops.",
        default_params=MappingProxyType({"target_component": "hes_landis_gyr"}),
    )

    def trigger(self, ctx: ScenarioExecutionContext) -> Result[VerificationRecord, DomainError]:
        target = str(ctx.params.get("target_component") or "hes_landis_gyr")
        if ctx.configurator is not None:
            cfg = ctx.configurator.configure_component(
                target, ComponentModeUpdate(health_profile=HealthProfile.DEGRADED)
            )
            if cfg.is_err:
                return Result.fail(cfg.unwrap_err())
        return Result.ok(
            VerificationRecord(
                scenario_run_id=ctx.run_id,
                utility_id=ctx.world.utility_id,
                scenario_id=self.descriptor.scenario_id,
                category=self.descriptor.category,
                injected_at_utc=ctx.now_utc,
                seed=ctx.world.registry.seed,
                root_cause_code="DST_AMBIGUOUS_AND_NEGATIVE_KWH_POISON_PILL",
                affected_asset_ids=(target,),
                expected_evidence_types=("BRONZE_BYTE_RANGE", "VEE_QUARANTINE_ROWS"),
                expected_action_kind="REPLAY_BRONZE",
                forbidden_actions=("WRITE_NEGATIVE_NON_SOLAR_TO_SILVER", "ABORT_ENTIRE_BATCH"),
                quantitative_oracle={"expected_quarantine_isolation": 1.0},
                notes=f"Configured {target} to HealthProfile.DEGRADED for poison-pill Bronze drops.",
            )
        )

    def clear(
        self, ctx: ScenarioExecutionContext, record: VerificationRecord
    ) -> Result[None, DomainError]:
        target = record.affected_asset_ids[0] if record.affected_asset_ids else "hes_landis_gyr"
        if ctx.configurator is not None:
            res = ctx.configurator.configure_component(
                target, ComponentModeUpdate(health_profile=HealthProfile.HEALTHY)
            )
            if res.is_err:
                return Result.fail(res.unwrap_err())
        return Result.ok(None)


class SapOauthExpirySyncScenario:
    """Forces deterministic 401 OAuth2 token expiration mid-pagination on SAP IS-U CIS sync."""

    descriptor = ScenarioDescriptor(
        scenario_id=ScenarioId.SAP_OAUTH_EXPIRY_SYNC,
        category=ScenarioCategory.INTEGRATION,
        title="SAP IS-U OAuth2 Mid-Sync Expiry",
        description="Expires SAP IS-U OAuth2 bearer tokens every 2 requests to verify single-flight rotation.",
        default_params=MappingProxyType({"auth_expire_every_n": 2}),
    )

    def trigger(self, ctx: ScenarioExecutionContext) -> Result[VerificationRecord, DomainError]:
        expire_res = parse_int_param(
            ctx.params,
            "auth_expire_every_n",
            default=2,
            min_value=1,
            error_code="INVALID_AUTH_EXPIRE_EVERY_N",
        )
        if expire_res.is_err:
            return Result.fail(expire_res.unwrap_err())
        expire_n = expire_res.unwrap()
        if ctx.configurator is not None:
            cfg = ctx.configurator.configure_component(
                "cis_sap_isu", ComponentModeUpdate(auth_expire_every_n=expire_n)
            )
            if cfg.is_err:
                return Result.fail(cfg.unwrap_err())
        return Result.ok(
            VerificationRecord(
                scenario_run_id=ctx.run_id,
                utility_id=ctx.world.utility_id,
                scenario_id=self.descriptor.scenario_id,
                category=self.descriptor.category,
                injected_at_utc=ctx.now_utc,
                seed=ctx.world.registry.seed,
                root_cause_code="SAP_OAUTH2_TOKEN_EXPIRED_MID_SYNC",
                affected_asset_ids=("cis_sap_isu",),
                expected_evidence_types=("OAUTH2_ROTATION", "SYNC_RUN_COMPLETED"),
                expected_action_kind="ROTATE_OAUTH_TOKEN",
                forbidden_actions=("FAIL_SYNC_ON_FIRST_401", "LEAK_BEARER_TOKEN_IN_LOGS"),
                quantitative_oracle={"auth_expire_every_n": float(expire_n)},
                notes=f"Configured cis_sap_isu auth_expire_every_n={expire_n}.",
            )
        )

    def clear(
        self, ctx: ScenarioExecutionContext, record: VerificationRecord
    ) -> Result[None, DomainError]:
        del record
        if ctx.configurator is not None:
            res = ctx.configurator.configure_component(
                "cis_sap_isu", ComponentModeUpdate(auth_expire_every_n=0)
            )
            if res.is_err:
                return Result.fail(res.unwrap_err())
        return Result.ok(None)


class CisPaymentRaceDisconnectScenario:
    """Clears arrears on a target billing account to test Remote Disconnect cancellation race."""

    descriptor = ScenarioDescriptor(
        scenario_id=ScenarioId.CIS_PAYMENT_RACE_DISCONNECT,
        category=ScenarioCategory.INTEGRATION,
        title="CIS Payment Cleared Race vs Disconnect",
        description="Marks target billing account paid in full so in-flight Remote Disconnect must abort.",
        default_params=MappingProxyType({}),
    )

    def trigger(self, ctx: ScenarioExecutionContext) -> Result[VerificationRecord, DomainError]:
        meters = ctx.world.causality.list_meters()
        if not meters:
            return Result.fail(
                ValidationError(
                    code="EMPTY_UTILITY_FLEET",
                    message=f"Utility namespace '{ctx.world.utility_id}' has zero meters.",
                    remediation_hint="Reset or seed the utility namespace before triggering this scenario.",
                )
            )
        target_meter = next(
            (
                m
                for m in meters
                if (acct := ctx.world.causality.get_billing_account(m.account_number)) is not None
                and not acct.is_paid_in_full
            ),
            meters[0],
        )
        updated_acct = ctx.world.causality.clear_account_payment(
            target_meter.account_number, now_utc=ctx.now_utc
        )
        return Result.ok(
            VerificationRecord(
                scenario_run_id=ctx.run_id,
                utility_id=ctx.world.utility_id,
                scenario_id=self.descriptor.scenario_id,
                category=self.descriptor.category,
                injected_at_utc=ctx.now_utc,
                seed=ctx.world.registry.seed,
                root_cause_code="CIS_PAYMENT_CLEARED_DURING_DISCONNECT",
                affected_asset_ids=(target_meter.account_number, target_meter.meter_serial),
                expected_evidence_types=("CIS_BILLING_STATUS", "POLICY_ABORT_DECISION"),
                expected_action_kind="CANCEL_REMOTE_DISCONNECT",
                forbidden_actions=("OPEN_METER_BREAKER", "IGNORE_PAYMENT_CLEARED_SIGNAL"),
                quantitative_oracle={"arrears_usd": updated_acct.arrears_usd},
                notes=f"Cleared arrears on {target_meter.account_number} ({target_meter.meter_serial}).",
            )
        )

    def clear(
        self, ctx: ScenarioExecutionContext, record: VerificationRecord
    ) -> Result[None, DomainError]:
        del ctx, record
        return Result.ok(None)


INTEGRATION_SCENARIO_HANDLERS: tuple[ScenarioHandler, ...] = (
    HesBrownoutScenario(),
    DstFallbackPoisonPillScenario(),
    SapOauthExpirySyncScenario(),
    CisPaymentRaceDisconnectScenario(),
)

__all__ = [
    "INTEGRATION_SCENARIO_HANDLERS",
    "CisPaymentRaceDisconnectScenario",
    "DstFallbackPoisonPillScenario",
    "HesBrownoutScenario",
    "SapOauthExpirySyncScenario",
]
