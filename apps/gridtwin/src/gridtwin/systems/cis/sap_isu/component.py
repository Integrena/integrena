"""Independent SAP IS-U CIS utility app simulator component lifecycle adapter."""

from __future__ import annotations

import threading
from datetime import UTC, datetime

from fastapi import FastAPI

from gridtwin.chaos import (
    ComponentModeUpdate,
    ComponentStatusSnapshot,
    ComponentTickResult,
    HealthProfile,
    LoadProfile,
    UtilityComponentKind,
    resolve_default_profile,
    resolve_updated_profile,
)
from gridtwin.domain.ports import CorrelationLane
from gridtwin.systems.cis.sap_isu.app import create_sap_isu_simulator_app
from gridtwin.systems.cis.sap_isu.state import ORDER_TYPES, SapIsuSimulatorState
from gridtwin.systems.common.correlation_tracker import CorrelationTracker
from gridtwin.systems.common.living_mutations import build_cis_onboarding_bundle
from gridtwin.systems.common.ports import WebhookTransportPort
from gridtwin.systems.common.webhook_dispatcher import SignedWebhookDispatcher
from gridtwin.world import UtilityAssetRegistry, WorldRuntime
from seedwork import DomainError, JsonDict, Result


class SapIsuCisComponent:
    """Independent SAP IS-U CIS simulator implementing UtilitySimulatorComponentPort."""

    def __init__(
        self,
        *,
        registry: UtilityAssetRegistry,
        world: WorldRuntime | None = None,
        correlation_tracker: CorrelationTracker | None = None,
        webhook_transport: WebhookTransportPort | None = None,
        target_webhook_url: str | None = None,
        webhook_secret: str | None = None,
        require_auth: bool = False,
        initial_load: LoadProfile = LoadProfile.NORMAL,
        initial_health: HealthProfile = HealthProfile.HEALTHY,
        seed: int = 101,
        id_namespace: str = "",
    ) -> None:
        self._registry = registry
        self._world = world
        self._correlation_tracker = correlation_tracker
        self._webhook_transport = webhook_transport
        self._initial_target_webhook_url = target_webhook_url
        self._initial_webhook_secret = webhook_secret
        self._target_webhook_url = target_webhook_url
        self._webhook_secret = webhook_secret
        self._initial_load = initial_load
        self._initial_health = initial_health
        self._seed = seed
        self._webhook_dispatcher = SignedWebhookDispatcher()
        self._lock = threading.Lock()
        self._profile = resolve_default_profile(
            UtilityComponentKind.CIS,
            initial_load,
            initial_health,
            seed=seed,
        )
        self._emitted_total = 0
        self._webhooks_delivered = 0
        self._emit_errors = 0
        self._discovery_served = 0
        self._tick_seq = 0
        self._last_tick_at_utc: datetime | None = None

        app, state = create_sap_isu_simulator_app(
            chaos_policy=self._profile.chaos_policy,
            registry=self._registry,
            world=self._world,
            require_auth=require_auth,
            auth_expire_every_n=self._profile.auth_expire_every_n,
            default_page_size_fn=lambda: self._profile.page_size,
            is_degraded_fn=lambda: self._profile.health_profile is HealthProfile.DEGRADED,
            on_request_served=self._record_discovery_served,
            id_namespace=id_namespace,
        )
        self._app = app
        self._state = state

    def _record_discovery_served(self, count: int) -> None:
        with self._lock:
            self._discovery_served += count

    @property
    def component_id(self) -> str:
        return "cis_sap_isu"

    @property
    def kind(self) -> UtilityComponentKind:
        return UtilityComponentKind.CIS

    @property
    def mount_path(self) -> str:
        return "/cis/sap-isu"

    @property
    def app(self) -> FastAPI:
        return self._app

    @property
    def state(self) -> SapIsuSimulatorState:
        return self._state

    def get_status(self) -> ComponentStatusSnapshot:
        with self._lock:
            profile = self._profile
            emitted = self._emitted_total
            webhooks_delivered = self._webhooks_delivered
            emit_errors = self._emit_errors
            discovery_served = self._discovery_served
            last_tick = self._last_tick_at_utc
        return ComponentStatusSnapshot(
            component_id=self.component_id,
            kind=self.kind,
            mount_path=self.mount_path,
            load_profile=profile.load_profile,
            health_profile=profile.health_profile,
            events_per_minute=profile.events_per_minute,
            batch_size=profile.batch_size,
            page_size=profile.page_size,
            emitted_total=emitted,
            received_total=(
                self._state.sap_requests_log.total_count
                + self._state.billing_status_requests.total_count
                + discovery_served
            ),
            duplicate_attempts=self._state.duplicate_delivery_attempts,
            fault_counts=self._state.chaos.snapshot_counts(),
            emit_errors=emit_errors,
            last_tick_at_utc=last_tick,
            webhooks_delivered=webhooks_delivered,
            discovery_records_served=discovery_served,
        )

    def configure(
        self,
        update: ComponentModeUpdate,
    ) -> Result[ComponentStatusSnapshot, DomainError]:
        with self._lock:
            upd_res = resolve_updated_profile(
                UtilityComponentKind.CIS,
                self._profile,
                update,
                seed=self._seed,
            )
            if upd_res.is_err:
                return Result.fail(upd_res.unwrap_err())
            new_profile, chaos_changed = upd_res.unwrap()
            self._profile = new_profile
            if update.target_webhook_url is not None:
                self._target_webhook_url = update.target_webhook_url.strip()
            if update.webhook_secret is not None:
                self._webhook_secret = update.webhook_secret
            if chaos_changed:
                self._state.chaos.reset(new_profile.chaos_policy)
            self._state.oauth.set_expire_every_n(new_profile.auth_expire_every_n)
        return Result.ok(self.get_status())

    async def emit_tick(
        self,
        *,
        now_utc: datetime,
    ) -> Result[ComponentTickResult, DomainError]:
        ts = now_utc.astimezone(UTC)
        with self._lock:
            profile = self._profile
            webhook_url = self._target_webhook_url
            webhook_secret = self._webhook_secret
            if profile.load_profile is LoadProfile.PAUSED:
                self._last_tick_at_utc = ts
                return Result.ok(
                    ComponentTickResult(
                        component_id=self.component_id,
                        kind=self.kind,
                        load_profile=profile.load_profile,
                        health_profile=profile.health_profile,
                        emitted_count=0,
                        ticked_at_utc=ts,
                    )
                )
            self._tick_seq += 1
            tick_seq = self._tick_seq

        serials = self._registry.all_meter_serials()
        if not serials:
            return Result.ok(
                ComponentTickResult(
                    component_id=self.component_id,
                    kind=self.kind,
                    load_profile=profile.load_profile,
                    health_profile=profile.health_profile,
                    emitted_count=0,
                    ticked_at_utc=ts,
                )
            )

        records: list[JsonDict] = []
        errors: list[str] = []
        iso_ts = ts.isoformat()
        for idx in range(profile.batch_size):
            serial = serials[(tick_seq + idx) % len(serials)]
            topo = self._registry.topology_for_meter(serial)
            sp_code = str(topo["service_point_code"]) if topo is not None else f"SP-{idx + 1:05d}"
            consumer_rec, premise_rec, sp_rec = build_cis_onboarding_bundle(
                tick_seq=tick_seq,
                idx=idx,
                iso_ts=iso_ts,
            )
            order_rec: JsonDict = {
                "external_order_id": f"CIS-SO-SIM-T{tick_seq:05d}-{idx + 1:04d}",
                "service_point_id": sp_code,
                "order_type": ORDER_TYPES[(tick_seq + idx) % len(ORDER_TYPES)],
                "status": "VALIDATED",
                "meter_serial": serial,
                "requested_at_utc": iso_ts,
                "updated_at_utc": iso_ts,
            }
            for ent_name, rec in (
                ("Consumers", consumer_rec),
                ("Premises", premise_rec),
                ("ServicePoints", sp_rec),
                ("ServiceOrders", order_rec),
            ):
                mut_res = self._registry.record_mutation(ent_name, rec, recorded_at_utc=ts)
                if mut_res.is_err:
                    mut_err = mut_res.unwrap_err()
                    errors.append(f"mutation:{ent_name}:{mut_err.code}:{mut_err.message}")
            records.append(order_rec)

        webhook_deliveries = 0
        wh_corr_id = (
            self._correlation_tracker.next_correlation_id(prefix="gtn-corr-cis")
            if self._correlation_tracker is not None
            else None
        )
        dispatch_res = await self._webhook_dispatcher.dispatch(
            component_id=self.component_id,
            transport=self._webhook_transport,
            target_url=webhook_url,
            secret=webhook_secret,
            records=records,
            now_utc=ts,
            correlation_id=wh_corr_id,
        )
        if dispatch_res.is_err:
            err = dispatch_res.unwrap_err()
            errors.append(f"webhook:{err.code}:{err.message}")
        elif dispatch_res.unwrap() is not None:
            webhook_deliveries = 1
            if self._correlation_tracker is not None and wh_corr_id is not None:
                self._correlation_tracker.record_emitted(
                    wh_corr_id,
                    component_id=self.component_id,
                    lane=CorrelationLane.WEBHOOK,
                    recorded_at_utc=ts,
                )

        with self._lock:
            self._emitted_total += len(records)
            self._webhooks_delivered += webhook_deliveries
            self._emit_errors += len(errors)
            self._last_tick_at_utc = ts

        return Result.ok(
            ComponentTickResult(
                component_id=self.component_id,
                kind=self.kind,
                load_profile=profile.load_profile,
                health_profile=profile.health_profile,
                emitted_count=len(records),
                webhook_deliveries=webhook_deliveries,
                errors=tuple(errors),
                ticked_at_utc=ts,
            )
        )

    def reset(self) -> None:
        with self._lock:
            self._profile = resolve_default_profile(
                UtilityComponentKind.CIS,
                self._initial_load,
                self._initial_health,
                seed=self._seed,
            )
            self._target_webhook_url = self._initial_target_webhook_url
            self._webhook_secret = self._initial_webhook_secret
            self._state.chaos.reset(self._profile.chaos_policy)
            self._state.idempotency.reset()
            self._state.oauth.reset(expire_every_n=self._profile.auth_expire_every_n)
            self._state.clear_entities()
            self._state.sap_requests_log.clear()
            self._state.clear_billing_overrides()
            self._state.billing_status_requests.clear()
            self._emitted_total = 0
            self._webhooks_delivered = 0
            self._emit_errors = 0
            self._discovery_served = 0
            self._tick_seq = 0
            self._last_tick_at_utc = None
