"""End-to-end verification of all 8 HES On-Demand Profile Read use cases against the live ZONOS ASGI simulator."""

from __future__ import annotations

import asyncio
import json
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import cast

import pytest

from connections import (
    ConnectionAuthType,
    ConnectionSpec,
    ConnectionStatus,
    ResolvedConnectionAuth,
)
from connectors.apps.zonos.entities.profiles import ZonosProfileClient
from delivery_ledger import DeliveryReceipt, DeliveryTransport
from energy.domain.models import (
    DEFAULT_DIAGNOSTIC_SENTINEL_OBIS_CANONICAL,
    PROFILE_READ_CATALOG,
    EnergyConnectionCategory,
    EnergyEntity,
    MeterAsset,
    MeterHesBinding,
    ObisCode,
    ProfileCommandDestination,
    ProfileReadBatch,
    ProfileReadBatchStatus,
    ProfileReadCommand,
    ProfileReadCommandStatus,
    ProfileReadName,
    ProfileReadPolicyConfig,
    ProfileReadPriority,
    ProfileReadRepositoryPort,
)
from energy.use_cases.profile_read.activities import execute_single_profile_command
from gridtwin.systems.common.asgi_transport import AsgiHttpClientAdapter
from gridtwin.systems.hes.zonos.server import create_zonos_simulator_app
from runtime.worker import RuntimeContext
from seedwork import ConnectionProtocol, DomainError, Result
from storage.adapters.filesystem import FileSystemObjectStorage
from storage.bronze import BronzeArchiveReceipt, archive_bronze_payload

_T0 = datetime(2026, 12, 10, 6, 0, 0, tzinfo=UTC)
_ACTIVE_ENERGY_IMPORT_OBIS_DOTTED = "1.0.1.8.0.255"


@dataclass(frozen=True)
class CapturedMdmsKafkaMessage:
    topic: str
    key: str
    idempotency_key: str
    entity_type: str | None
    entity_id: str | None
    contains_pii: bool
    payload: list[dict[str, object]]


class _InMemoryProfileRepo:
    def __init__(self, batch: ProfileReadBatch, command: ProfileReadCommand) -> None:
        self.batch = batch
        self.commands: dict[str, ProfileReadCommand] = {command.id: command}

    async def mark_command_terminal(
        self,
        *,
        command_id: str,
        status: ProfileReadCommandStatus,
        attempts_used: int,
        records_published: int,
        delivery_ledger_id: str | None,
        status_delivery_ledger_id: str | None,
        bronze_uri: str | None,
        hes_vendor: str | None,
        hes_connection_id: str | None,
        error_code: str | None,
        error_message: str | None,
        now_utc: datetime,
    ) -> Result[ProfileReadCommand, DomainError]:
        cur = self.commands[command_id]
        updated = ProfileReadCommand(
            id=cur.id,
            batch_id=cur.batch_id,
            device_id=cur.device_id,
            tracking_id=cur.tracking_id,
            status=status,
            attempts_used=attempts_used,
            next_attempt_at_utc=None,
            dispatch_lease_expires_at_utc=None,
            hes_vendor=hes_vendor,
            hes_connection_id=hes_connection_id,
            bronze_uri=bronze_uri,
            delivery_ledger_id=delivery_ledger_id,
            status_delivery_ledger_id=status_delivery_ledger_id,
            records_published=records_published,
            error_code=error_code,
            error_message=error_message,
            execution_started_at_utc=cur.execution_started_at_utc,
            completed_at_utc=now_utc,
            updated_at_utc=now_utc,
        )
        self.commands[command_id] = updated
        return Result.ok(updated)


class _E2EProfileRuntimeContext:
    def __init__(self, *, bronze_dir: Path) -> None:
        self._storage = FileSystemObjectStorage(bronze_dir)
        self.delivery_ledger_repo = None
        self.trace_record_link_repo = None
        self._hes_conn = ConnectionSpec(
            id="ig_con_zonos_sim",
            slug="zonos-sim",
            name="ZONOS Simulator HES",
            category=EnergyConnectionCategory.HES.value,
            vendor="zonos",
            protocol=ConnectionProtocol.REST,
            endpoint_url="https://zonos.sim.local",
            auth_type=ConnectionAuthType.NONE,
            status=ConnectionStatus.ACTIVE,
        )
        self.published: list[CapturedMdmsKafkaMessage] = []

    def clock(self) -> datetime:
        return _T0

    def as_runtime_context(self) -> RuntimeContext:
        return cast(RuntimeContext, self)

    async def resolve_connection(self, **_kwargs: object) -> Result[ConnectionSpec, DomainError]:
        return Result.ok(self._hes_conn)

    async def resolve_http_auth(
        self, _conn: ConnectionSpec
    ) -> Result[ResolvedConnectionAuth, DomainError]:
        return Result.ok(ResolvedConnectionAuth(headers={}))

    async def archive_bronze(
        self, *, stream_name: str, batch_id: str, payload_bytes: bytes
    ) -> Result[BronzeArchiveReceipt, DomainError]:
        return await archive_bronze_payload(
            self._storage,
            stream_name=stream_name,
            batch_id=batch_id,
            payload_bytes=payload_bytes,
            partition_date_utc=self.clock(),
        )

    async def publish_kafka_idempotent(
        self,
        *,
        topic: str,
        key: str,
        payload_bytes: bytes,
        idempotency_key: str,
        target_system: str,
        entity_type: str | None = None,
        entity_id: str | None = None,
        contains_pii: bool = False,
        **_kwargs: object,
    ) -> Result[DeliveryReceipt, DomainError]:
        parsed = json.loads(payload_bytes.decode("utf-8"))
        assert isinstance(parsed, list)
        self.published.append(
            CapturedMdmsKafkaMessage(
                topic=topic,
                key=key,
                idempotency_key=idempotency_key,
                entity_type=entity_type,
                entity_id=entity_id,
                contains_pii=contains_pii,
                payload=parsed,
            )
        )
        return Result.ok(
            DeliveryReceipt(
                delivery_ledger_id=f"ig_dlv_{len(self.published)}",
                idempotency_key=idempotency_key,
                transport=DeliveryTransport.KAFKA,
                target_system=target_system,
                external_ack_id=f"{topic}:0:{len(self.published)}",
                http_status_code=None,
                was_idempotent_replay=False,
            )
        )


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("profile_name", "destination"),
    list(PROFILE_READ_CATALOG.keys()),
    ids=[
        f"UC-{idx + 3:02d}-{name.value}-{dest.value}"
        for idx, (name, dest) in enumerate(PROFILE_READ_CATALOG)
    ],
)
async def test_all_eight_profile_read_use_cases_end_to_end_with_zonos_simulator(
    tmp_path: Path,
    profile_name: ProfileReadName,
    destination: ProfileCommandDestination,
) -> None:
    """Verify UC-03..UC-10: ZONOS ASGI sim -> Bronze WORM -> OBIS normalization -> MDMS Kafka."""
    app, sim_state = create_zonos_simulator_app()
    profile_client = ZonosProfileClient(http_client=AsgiHttpClientAdapter(app))
    ctx = _E2EProfileRuntimeContext(bronze_dir=tmp_path)
    spec = PROFILE_READ_CATALOG[(profile_name, destination)]
    needs_window = not (
        profile_name is ProfileReadName.INSTANTANEOUS_PROFILE
        and destination is ProfileCommandDestination.METER
    )
    start_utc = _T0 - timedelta(days=2) if needs_window else None
    end_utc = _T0 if needs_window else None

    batch = ProfileReadBatch(
        id=f"ig_prb_{profile_name.value.lower()}_{destination.value.lower()}",
        source_system="ORACLE_MDMS",
        request_id=f"REQ-{profile_name.value}-{destination.value}",
        request_fingerprint_sha256="f" * 64,
        key_reference="REF-1",
        profile_name=profile_name,
        profile_obis=spec.profile_obis_dotted,
        command_to=destination,
        priority=ProfileReadPriority.NORMAL,
        start_date_utc=start_utc,
        end_date_utc=end_utc,
        expiry_at_utc=_T0 + timedelta(hours=2),
        retry_count_limit=2,
        retry_interval_seconds=300,
        total_devices=1,
        succeeded_count=0,
        partial_count=0,
        no_data_count=0,
        failed_count=0,
        expired_count=0,
        status=ProfileReadBatchStatus.PROCESSING,
        temporal_workflow_id=f"profile-read:{profile_name.value}:{destination.value}",
        raw_event_id=None,
        ack_timestamp_utc=_T0,
        created_at_utc=_T0,
    )
    cmd = ProfileReadCommand(
        id="ig_prc_1",
        batch_id=batch.id,
        device_id="ZON-MTR-1001",
        tracking_id="MDMS/TRK:E2E-1",
        status=ProfileReadCommandStatus.DISPATCHING,
        attempts_used=0,
        next_attempt_at_utc=None,
        dispatch_lease_expires_at_utc=_T0 + timedelta(minutes=5),
        hes_vendor=None,
        hes_connection_id=None,
        bronze_uri=None,
        delivery_ledger_id=None,
        status_delivery_ledger_id=None,
        records_published=0,
        error_code=None,
        error_message=None,
        execution_started_at_utc=_T0,
        completed_at_utc=None,
        updated_at_utc=_T0,
    )
    repo = _InMemoryProfileRepo(batch, cmd)
    binding = MeterHesBinding(
        id="ig_mhb_1",
        meter_serial="ZON-MTR-1001",
        hes_vendor="zonos",
        hes_endpoint_key="zonos-sim",
        hes_device_id="ZON-MTR-1001",
        source_connection_id="ig_con_zonos_sim",
    )
    asset = MeterAsset(
        id="ig_mtr_1",
        meter_serial="ZON-MTR-1001",
        iana_timezone="Asia/Kolkata",
        effective_from_utc=_T0 - timedelta(days=30),
        service_point_code="SP-1",
        manufacturer="ZONOS",
        model_code="Z-300",
    )

    outcome_res = await execute_single_profile_command(
        ctx=ctx.as_runtime_context(),
        profile_repo=cast(ProfileReadRepositoryPort, repo),
        profile_clients={"zonos": profile_client},
        batch=batch,
        command=cmd,
        binding=binding,
        asset=asset,
        policy=ProfileReadPolicyConfig(),
        kafka_conn=None,
        sentinel_canonical_codes=frozenset({DEFAULT_DIAGNOSTIC_SENTINEL_OBIS_CANONICAL}),
    )

    assert outcome_res.is_ok, outcome_res.unwrap_err()
    outcome = outcome_res.unwrap()
    assert outcome.is_terminal is True
    assert outcome.is_retry_scheduled is False

    stored_cmd = repo.commands[cmd.id]
    assert stored_cmd.status is ProfileReadCommandStatus.SUCCESS
    assert stored_cmd.records_published >= 1
    assert stored_cmd.bronze_uri is not None
    assert sim_state.profile_read_requests.total_count == 1

    # Verify Bronze WORM file written to disk
    bronze_files = await asyncio.to_thread(lambda: list(tmp_path.rglob("*.json")))
    assert len(bronze_files) == 1

    # Verify MDMS Kafka message published with dotted OBIS and zero diagnostic sentinel
    assert len(ctx.published) == 1
    msg = ctx.published[0]
    assert msg.topic == profile_name.value
    assert msg.key == "ZON-MTR-1001"
    assert msg.entity_type == EnergyEntity.PROFILE_READ_COMMAND.value
    assert msg.contains_pii is False
    assert len(msg.payload) == 1
    entry = msg.payload[0]
    assert entry["status"] == ProfileReadCommandStatus.SUCCESS.value
    assert entry["trackingId"] == "MDMS/TRK:E2E-1"
    assert entry["profileObis"] == spec.profile_obis_dotted
    assert entry["responseFrom"] == destination.value
    profile_data = entry["profileData"]
    assert isinstance(profile_data, list) and len(profile_data) >= 1
    first_capture = profile_data[0]
    assert isinstance(first_capture, dict)
    raw_values = first_capture["values"]
    assert isinstance(raw_values, list) and len(raw_values) >= 1
    registers = {item["register"] for item in raw_values if isinstance(item, dict)}
    sentinel_dotted = ObisCode.parse(DEFAULT_DIAGNOSTIC_SENTINEL_OBIS_CANONICAL).unwrap().dotted
    assert sentinel_dotted not in registers
    assert _ACTIVE_ENERGY_IMPORT_OBIS_DOTTED in registers
