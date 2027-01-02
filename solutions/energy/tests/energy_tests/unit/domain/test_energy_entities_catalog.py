"""SRP unit tests for unified EnergyEntity registry, category disjointness, and transport guards."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

import pytest

from connections.domain import (
    ConnectionProtocol as ConnectionsProtocol,
)
from connections.domain import (
    PlatformConnectionCategory,
)
from energy.domain.models import (
    SYNCABLE_ENERGY_ENTITIES,
    CommandResponseMode,
    DeviceCommand,
    DeviceCommandBatch,
    DeviceCommandStatus,
    DeviceCommandType,
    DisconnectReasonCode,
    EnergyConnectionCategory,
    EnergyEntity,
    MeterHesBinding,
)
from replay.domain import ReplayKind as ReplayDomainKind
from seedwork import ConnectionProtocol, ReplayKind


@pytest.mark.unit
def test_energy_entity_explorer_key_resolves_for_exposed_entities() -> None:
    expected = {
        EnergyEntity.CONSUMER: "consumers",
        EnergyEntity.PREMISE: "premises",
        EnergyEntity.SERVICE_POINT: "service_points",
        EnergyEntity.METER_ASSET: "meter_assets",
        EnergyEntity.METER_HES_BINDING: "meter_hes_bindings",
        EnergyEntity.GRID_TOPOLOGY: "grid_topology",
        EnergyEntity.SERVICE_ORDER: "service_orders",
        EnergyEntity.WORK_ORDER: "work_orders",
        EnergyEntity.METER_EVENT: "meter_events",
        EnergyEntity.DEVICE_COMMAND: "device_commands",
        EnergyEntity.INTERVAL_READINGS: "interval_readings",
        EnergyEntity.OBIS_CODE: "obis_codes",
        EnergyEntity.PROFILE_READ_COMMAND: "profile_read_commands",
    }
    for entity, key in expected.items():
        assert entity.explorer_key == key


@pytest.mark.unit
def test_energy_entity_explorer_key_raises_for_internal_entities() -> None:
    for entity in (
        EnergyEntity.BATCH,
        EnergyEntity.EXTRACTION_SLICE,
        EnergyEntity.METER_EVENT_CLUSTER,
        EnergyEntity.DEVICE_COMMAND_BATCH,
    ):
        with pytest.raises(ValueError, match="does not expose a Data Explorer table key"):
            _ = entity.explorer_key


@pytest.mark.unit
def test_syncable_energy_entities_match_canonical_sync_targets() -> None:
    assert (
        frozenset(
            {
                EnergyEntity.CONSUMER,
                EnergyEntity.PREMISE,
                EnergyEntity.SERVICE_POINT,
                EnergyEntity.METER_ASSET,
                EnergyEntity.METER_HES_BINDING,
                EnergyEntity.GRID_TOPOLOGY,
                EnergyEntity.SERVICE_ORDER,
                EnergyEntity.WORK_ORDER,
                EnergyEntity.INTERVAL_READINGS,
            }
        )
        == SYNCABLE_ENERGY_ENTITIES
    )


@pytest.mark.unit
def test_energy_connection_category_is_disjoint_from_platform_categories() -> None:
    energy_vals = {c.value for c in EnergyConnectionCategory}
    platform_vals = {c.value for c in PlatformConnectionCategory}
    assert energy_vals == {"HES", "MDM", "GIS", "EAM", "OMS"}
    assert energy_vals.isdisjoint(platform_vals)


@pytest.mark.unit
def test_platform_protocol_enum_shares_seedwork_identity() -> None:
    assert ConnectionsProtocol is ConnectionProtocol


@pytest.mark.unit
def test_platform_replay_kind_enum_shares_seedwork_identity() -> None:
    assert ReplayDomainKind is ReplayKind


@pytest.mark.unit
def test_meter_hes_binding_rejects_webhook_protocol() -> None:
    res = MeterHesBinding.create(
        meter_serial="MTR-1001",
        hes_vendor="zonos",
        hes_endpoint_key="zonos-primary",
        hes_device_id="DEV-1001",
        protocol=ConnectionProtocol.WEBHOOK,
    )
    assert res.is_err
    assert res.unwrap_err().code == "INVALID_HES_PROTOCOL"


@pytest.mark.unit
def test_device_command_batch_rejects_unsupported_source_transport() -> None:
    now = datetime(2026, 6, 1, 12, 0, tzinfo=UTC)
    res = DeviceCommandBatch.create(
        external_batch_id="bat-1",
        source_system="oracle_mdm",
        source_transport=ConnectionProtocol.SOAP,
        command_type=DeviceCommandType.REMOTE_DISCONNECT,
        response_mode=CommandResponseMode.AGGREGATED_FINAL,
        callback_transport=ConnectionProtocol.WEBHOOK,
        expires_at_utc=now + timedelta(hours=1),
        total_count=1,
        now_utc=now,
    )
    assert res.is_err
    assert res.unwrap_err().code == "INVALID_COMMAND_TRANSPORT"


@pytest.mark.unit
def test_device_command_batch_rejects_unsupported_callback_transport() -> None:
    now = datetime(2026, 6, 1, 12, 0, tzinfo=UTC)
    res = DeviceCommandBatch.create(
        external_batch_id="bat-2",
        source_system="oracle_mdm",
        source_transport=ConnectionProtocol.WEBHOOK,
        command_type=DeviceCommandType.REMOTE_DISCONNECT,
        response_mode=CommandResponseMode.AGGREGATED_FINAL,
        callback_transport=ConnectionProtocol.SFTP,
        expires_at_utc=now + timedelta(hours=1),
        total_count=1,
        now_utc=now,
    )
    assert res.is_err
    assert res.unwrap_err().code == "INVALID_COMMAND_TRANSPORT"


@pytest.mark.unit
def test_device_command_rejects_unsupported_hes_transport() -> None:
    now = datetime(2026, 6, 1, 12, 0, tzinfo=UTC)
    cmd = DeviceCommand.create(
        batch_id="ig_dcb_1",
        external_command_id="ext-1",
        meter_serial="MTR-1001",
        expires_at_utc=now + timedelta(hours=1),
    ).unwrap()

    async_res = cmd.mark_dispatched_async(
        hes_vendor="itron",
        hes_connection_id="ig_con_1",
        hes_transport=ConnectionProtocol.SOAP,
        hes_device_id="DEV-1001",
        hes_command_id="hes-cmd-1",
        hes_delivery_ledger_id="ig_dlv_1",
        dispatched_at_utc=now,
    )
    assert async_res.is_err
    assert async_res.unwrap_err().code == "INVALID_COMMAND_TRANSPORT"

    term_res = cmd.mark_terminal(
        status=DeviceCommandStatus.SUCCEEDED,
        reason_code=DisconnectReasonCode.HES_DISCONNECTED,
        detail="ok",
        completed_at_utc=now,
        hes_transport=ConnectionProtocol.SFTP,
    )
    assert term_res.is_err
    assert term_res.unwrap_err().code == "INVALID_COMMAND_TRANSPORT"
