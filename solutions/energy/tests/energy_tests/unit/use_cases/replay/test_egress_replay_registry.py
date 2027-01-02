"""Unit tests for OCP EgressReplayTargetRegistry across OMS, HES, MDM, and ERP deliveries."""

from __future__ import annotations

import hashlib
import json
from collections.abc import Awaitable, Callable, Mapping
from datetime import UTC, datetime
from typing import cast

import pytest
from temporalio.exceptions import ApplicationError

from connections import (
    ConnectionAuthType,
    ConnectionProtocol,
    ConnectionRepositoryPort,
    ConnectionSpec,
)
from connectors.runtime.outbound import (
    DeviceControlCommand,
    HesConnectorRegistry,
    HesDispatchAck,
    HesSliceDispatchSpec,
    MdmEgressRegistry,
)
from delivery_ledger import (
    DeliveryExecutionRequest,
    DeliveryExecutorPort,
    DeliveryLedgerEntry,
    DeliveryLedgerRepositoryPort,
    DeliveryReceipt,
    DeliveryStatus,
    DeliveryTransport,
    DeliveryTransportFailure,
    DeliveryTransportOutcome,
)
from energy.domain.models import EnergyConnectionCategory, EnergyEntity
from energy.use_cases.replay.activities import ReplayActivities
from energy.use_cases.replay.contracts import ReplayWorkflowInput
from http_client import HttpClientPort, HttpResponseSnapshot
from seedwork import DomainError, JsonDict, ReplayKind, Result

from ..workflows._fakes import (
    FakeMdmEgress,
    InMemoryExtractionJobRepo,
    InMemoryObjectStorage,
)

_NOW = datetime(2026, 6, 1, 12, 0, tzinfo=UTC)


class _DeliveryRepo:
    def __init__(self, entries: tuple[DeliveryLedgerEntry, ...]) -> None:
        self._by_id = {e.id: e for e in entries}

    async def get_by_id(self, delivery_id: str) -> DeliveryLedgerEntry | None:
        return self._by_id.get(delivery_id)


class _ConnectionRepo:
    def __init__(self, connections: tuple[ConnectionSpec, ...]) -> None:
        self._conns = connections

    async def list_connections(self) -> tuple[ConnectionSpec, ...]:
        return self._conns


class _FakeHttpClient:
    def __init__(self) -> None:
        self.posted: list[tuple[str, bytes, Mapping[str, str]]] = []

    async def request(
        self,
        method: str,
        url: str,
        *,
        content: bytes = b"",
        headers: Mapping[str, str] | None = None,
    ) -> Result[HttpResponseSnapshot, DomainError]:
        _ = method
        self.posted.append((url, content, dict(headers or {})))
        return Result.ok(
            HttpResponseSnapshot(
                status_code=200,
                url=url,
                body_bytes=b'{"id":"OMS-INC-99"}',
                headers={"content-type": "application/json"},
                attempts=1,
            )
        )


class _PassThroughDeliveryExecutor:
    async def execute(
        self,
        request: DeliveryExecutionRequest,
        send_fn: Callable[
            [], Awaitable[Result[DeliveryTransportOutcome, DeliveryTransportFailure]]
        ],
    ) -> Result[DeliveryReceipt, DomainError]:
        res = await send_fn()
        assert res.is_ok
        out = res.unwrap()
        return Result.ok(
            DeliveryReceipt(
                delivery_ledger_id="ig_dlv_replayed_1",
                idempotency_key=request.idempotency_key,
                target_system=request.target_system,
                transport=request.transport,
                http_status_code=out.http_status_code,
                external_ack_id=out.external_ack_id,
            )
        )


class _FakeHesCommandConnector:
    def __init__(self, vendor: str) -> None:
        self._vendor = vendor
        self.commands: list[DeviceControlCommand] = []

    @property
    def vendor_key(self) -> str:
        return self._vendor

    async def dispatch_interval_extract(
        self, slice_spec: HesSliceDispatchSpec
    ) -> Result[HesDispatchAck, DomainError]:
        _ = slice_spec
        raise AssertionError("not used")

    async def send_device_command(
        self, command: DeviceControlCommand
    ) -> Result[HesDispatchAck, DomainError]:
        self.commands.append(command)
        return Result.ok(
            HesDispatchAck(
                vendor_key=self._vendor,
                external_request_id=f"hes-ack-{command.command_id}",
                accepted_at_utc=_NOW,
                http_status_code=202,
                delivery_ledger_id="ig_dlv_hes_replayed",
            )
        )


def _ledger_entry(
    *,
    entry_id: str,
    target_system: str,
    entity_type: str,
    status: DeliveryStatus,
    payload: JsonDict,
) -> DeliveryLedgerEntry:
    raw = json.dumps(payload, sort_keys=True, separators=(",", ":")).encode("utf-8")
    return DeliveryLedgerEntry(
        id=entry_id,
        idempotency_key=f"idem:{entry_id}",
        target_system=target_system,
        transport=DeliveryTransport.REST,
        status=status,
        record_count=1,
        payload_sha256=hashlib.sha256(raw).hexdigest(),
        entity_type=entity_type,
        entity_id="ig_ent_1",
        request_payload_json=payload,
        created_at_utc=_NOW,
        updated_at_utc=_NOW,
    )


@pytest.mark.unit
async def test_egress_replay_registry_dispatches_oms_hes_deliveries() -> None:
    oms_conn = ConnectionSpec.create(
        slug="utility-oms",
        name="Utility OMS",
        category=EnergyConnectionCategory.OMS,
        vendor="oracle_nms",
        protocol=ConnectionProtocol.REST,
        endpoint_url="https://oms.utility.local",
        auth_type=ConnectionAuthType.NONE,
        now_utc=_NOW,
    ).unwrap()
    oms_entry = _ledger_entry(
        entry_id="ig_dlv_oms_1",
        target_system="oms",
        entity_type=EnergyEntity.METER_EVENT.value,
        status=DeliveryStatus.FAILED,
        payload={"feeder_id": "FDR-1", "outage_count": 3},
    )
    hes_entry = _ledger_entry(
        entry_id="ig_dlv_hes_1",
        target_system="itron",
        entity_type=EnergyEntity.DEVICE_COMMAND.value,
        status=DeliveryStatus.FAILED,
        payload={
            "command_id": "cmd-1",
            "meter_serial": "M-100",
            "command_type": "REMOTE_DISCONNECT",
        },
    )
    delivered_entry = _ledger_entry(
        entry_id="ig_dlv_done_1",
        target_system="oms",
        entity_type=EnergyEntity.METER_EVENT.value,
        status=DeliveryStatus.DELIVERED,
        payload={"feeder_id": "FDR-1"},
    )
    unknown_entry = _ledger_entry(
        entry_id="ig_dlv_unk_1",
        target_system="unknown_erp",
        entity_type=EnergyEntity.METER_EVENT.value,
        status=DeliveryStatus.FAILED,
        payload={"x": 1},
    )

    http = _FakeHttpClient()
    hes = _FakeHesCommandConnector("itron")
    acts = ReplayActivities(
        extraction_job_repo=InMemoryExtractionJobRepo(),
        object_storage=InMemoryObjectStorage(),
        delivery_ledger_repo=cast(
            DeliveryLedgerRepositoryPort,
            _DeliveryRepo((oms_entry, hes_entry, delivered_entry, unknown_entry)),
        ),
        hes_registry=HesConnectorRegistry((hes,)),
        mdm_registry=MdmEgressRegistry((FakeMdmEgress(),)),
        connection_repo=cast(ConnectionRepositoryPort, _ConnectionRepo((oms_conn,))),
        http_client=cast(HttpClientPort, http),
        delivery_executor=cast(DeliveryExecutorPort, _PassThroughDeliveryExecutor()),
        clock=lambda: _NOW,
    )

    oms_out = await acts.execute_replay(
        ReplayWorkflowInput(
            replay_kind=ReplayKind.DELIVERY_REPLAY.value,
            target_id="ig_dlv_oms_1",
            correlation_id="corr-oms-1",
            actor_subject="ops_admin",
            reason="OMS recovered",
            trace_id="ig_trc_oms_replay",
        )
    )
    assert oms_out.status == "COMPLETED"
    assert oms_out.external_ack_id == "OMS-INC-99"
    assert http.posted[0][0] == "https://oms.utility.local/oms/v1/outages"

    hes_out = await acts.execute_replay(
        ReplayWorkflowInput(
            replay_kind=ReplayKind.DELIVERY_REPLAY.value,
            target_id="ig_dlv_hes_1",
            correlation_id="corr-hes-1",
            actor_subject="ops_admin",
            reason="HES recovered",
            trace_id="ig_trc_hes_replay",
        )
    )
    assert hes_out.status == "COMPLETED"
    assert hes_out.external_ack_id == "hes-ack-cmd-1"
    assert hes.commands[0].meter_serial == "M-100"

    with pytest.raises(ApplicationError) as done_exc:
        await acts.execute_replay(
            ReplayWorkflowInput(
                replay_kind=ReplayKind.DELIVERY_REPLAY.value,
                target_id="ig_dlv_done_1",
                correlation_id="corr-done",
                actor_subject="ops_admin",
                reason="Duplicate attempt",
            )
        )
    assert done_exc.value.non_retryable
    assert done_exc.value.type == "DELIVERY_ALREADY_FINALIZED"

    with pytest.raises(ApplicationError) as unk_exc:
        await acts.execute_replay(
            ReplayWorkflowInput(
                replay_kind=ReplayKind.DELIVERY_REPLAY.value,
                target_id="ig_dlv_unk_1",
                correlation_id="corr-unk",
                actor_subject="ops_admin",
                reason="Unknown target",
            )
        )
    assert unk_exc.value.non_retryable
    assert unk_exc.value.type == "CONNECTOR_NOT_REGISTERED"

    oms_conn_2 = ConnectionSpec.create(
        slug="utility-oms-backup",
        name="Utility OMS Backup",
        category=EnergyConnectionCategory.OMS,
        vendor="oracle_nms",
        protocol=ConnectionProtocol.REST,
        endpoint_url="https://oms2.utility.local",
        auth_type=ConnectionAuthType.NONE,
        now_utc=_NOW,
    ).unwrap()
    ambiguous_acts = ReplayActivities(
        extraction_job_repo=InMemoryExtractionJobRepo(),
        object_storage=InMemoryObjectStorage(),
        delivery_ledger_repo=cast(DeliveryLedgerRepositoryPort, _DeliveryRepo((oms_entry,))),
        connection_repo=cast(ConnectionRepositoryPort, _ConnectionRepo((oms_conn, oms_conn_2))),
        http_client=cast(HttpClientPort, http),
        delivery_executor=cast(DeliveryExecutorPort, _PassThroughDeliveryExecutor()),
        clock=lambda: _NOW,
    )
    with pytest.raises(ApplicationError) as amb_exc:
        await ambiguous_acts.execute_replay(
            ReplayWorkflowInput(
                replay_kind=ReplayKind.DELIVERY_REPLAY.value,
                target_id="ig_dlv_oms_1",
                correlation_id="corr-oms-amb",
                actor_subject="ops_admin",
                reason="Ambiguous OMS check",
            )
        )
    assert amb_exc.value.non_retryable
    assert amb_exc.value.type == "OMS_CONNECTION_AMBIGUOUS"
