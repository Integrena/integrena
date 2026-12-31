"""Unit tests for Profile Read Kafka DIRECT_INGEST Step-2 callbacks and surgical replay."""

from __future__ import annotations

import json
from pathlib import Path
from types import SimpleNamespace

import pytest

from audit.stream_archive.archiver import StreamAuditArchiverHandler
from audit.stream_archive.ports import PayloadReadSource
from audit.stream_archive.reader import TieredAuditPayloadReader
from audit.stream_archive.tap import KafkaStreamAuditTap
from correlation import (
    WorkflowLink,
    WorkflowLinkBindOutcome,
    WorkflowLinkBindStatus,
    WorkflowLinkKind,
    WorkflowLinkStatus,
)
from energy.domain.models import ProfileReadCommandStatus
from energy.use_cases.profile_read.contracts import (
    PROFILE_READ_STREAM_DIRECT_TASK_QUEUE,
    WORKFLOW_INSTANTANEOUS_METER,
    WORKFLOW_INSTANTANEOUS_METER_KAFKA,
)
from energy.use_cases.profile_read.stream_handler import ProfileReadKafkaCallbackHandler
from energy.use_cases.profile_read.wiring import build_callback_mappers
from pubsub import (
    KAFKA_REPLAY_ID_HEADER,
    KAFKA_TRACE_ID_HEADER,
    ConsumerVerdict,
    InMemoryBatchConsumer,
    InMemoryEventBus,
    InMemoryMessagePublisher,
    InMemoryMessageSeekReader,
    ReceivedMessage,
)
from seedwork import DomainError, Result
from storage.adapters.filesystem import FileSystemObjectStorage

from ._fakes_kafka_stream import (
    _NOW,
    _FakeAssetRepo,
    _FakeDeliveryRepo,
    _FakeProfileRepo,
    _FakePublisher,
    _FakeRawEventRepo,
    _FakeWorkflowIndexRepo,
    _FakeWorkflowLinkRepo,
    _make_batch_and_cmd,
)


@pytest.mark.unit
@pytest.mark.asyncio
async def test_kafka_stream_step2_mixed_batch_compaction_surgical_replay(tmp_path: Path) -> None:
    batch, cmd, ok_link = _make_batch_and_cmd()
    exp_link = WorkflowLink.create(
        module_name="energy",
        root_workflow_id=batch.temporal_workflow_id,
        parent_workflow_id=batch.temporal_workflow_id,
        parent_workflow_type=WORKFLOW_INSTANTANEOUS_METER,
        child_workflow_id="ig_trc_child_init",
        child_workflow_type=WORKFLOW_INSTANTANEOUS_METER_KAFKA,
        link_kind=WorkflowLinkKind.ASYNC_CALLBACK,
        status=WorkflowLinkStatus.EXPIRED,
        correlation_key="zonos:JOB-EXP-1",
        item_label="MTR-EXP",
        vendor="zonos",
        clock=lambda: _NOW,
    )

    bus = InMemoryEventBus(num_partitions=1)
    tap_pub = InMemoryMessagePublisher(bus)
    await tap_pub.start()
    tap = KafkaStreamAuditTap(publisher=tap_pub, scheme="memory", clock=lambda: _NOW)
    pub = _FakePublisher()
    raw_repo = _FakeRawEventRepo()
    dlv_repo = _FakeDeliveryRepo()
    wf_link_repo = _FakeWorkflowLinkRepo(
        {
            "zonos:JOB-OK-1": WorkflowLinkBindOutcome(
                status=WorkflowLinkBindStatus.BOUND, link=ok_link
            ),
            "zonos:JOB-DUP-1": WorkflowLinkBindOutcome(
                status=WorkflowLinkBindStatus.DUPLICATE_CALLBACK, link=ok_link
            ),
            "zonos:JOB-EXP-1": WorkflowLinkBindOutcome(
                status=WorkflowLinkBindStatus.ALREADY_EXPIRED, link=exp_link
            ),
        }
    )
    wf_index_repo = _FakeWorkflowIndexRepo()
    profile_repo = _FakeProfileRepo(batch, cmd)

    async def _find_conn(**kwargs: object) -> Result[None, DomainError]:
        _ = kwargs
        return Result.ok(None)

    ctx = SimpleNamespace(
        clock=lambda: _NOW,
        policy_repo=None,
        find_connection=_find_conn,
        message_publisher=pub,
        stream_audit_tap=tap,
        raw_event_repo=raw_repo,
        delivery_ledger_repo=dlv_repo,
        workflow_link_repo=wf_link_repo,
        workflow_index_repo=wf_index_repo,
    )

    handler = ProfileReadKafkaCallbackHandler(
        ctx=ctx,  # type: ignore[arg-type]
        profile_repo=profile_repo,  # type: ignore[arg-type]
        meter_asset_repo=_FakeAssetRepo(),  # type: ignore[arg-type]
        obis_catalog_repo=None,
        callback_mappers=build_callback_mappers(),
    )

    valid_payload = json.dumps(
        {
            "hesJobId": "JOB-OK-1",
            "vendor": "zonos",
            "envelopes": [
                {
                    "success": True,
                    "value": [
                        {
                            "capturedAt": "2026-12-31T11:45:00Z",
                            "meteredValues": [
                                {"registerId": "1-0:1.8.0*255", "value": 42.5, "unit": "kWh"}
                            ],
                        }
                    ],
                }
            ],
        }
    ).encode("utf-8")

    msgs = [
        ReceivedMessage(
            topic="hes.profile_read.responses",
            ack_token="0:0",
            key="MTR-1001",
            payload_bytes=valid_payload,
            headers={},
            timestamp_utc=_NOW,
            message_id="m0",
            partition=0,
            offset=0,
        ),
        ReceivedMessage(
            topic="hes.profile_read.responses",
            ack_token="0:1",
            key="BAD",
            payload_bytes=b"{not-valid-json",
            headers={},
            timestamp_utc=_NOW,
            message_id="m1",
            partition=0,
            offset=1,
        ),
        ReceivedMessage(
            topic="hes.profile_read.responses",
            ack_token="0:2",
            key="DUP",
            payload_bytes=b'{"hesJobId":"JOB-DUP-1","vendor":"zonos","envelopes":[]}',
            headers={},
            timestamp_utc=_NOW,
            message_id="m2",
            partition=0,
            offset=2,
        ),
        ReceivedMessage(
            topic="hes.profile_read.responses",
            ack_token="0:3",
            key="EXP",
            payload_bytes=b'{"hesJobId":"JOB-EXP-1","vendor":"zonos","envelopes":[]}',
            headers={},
            timestamp_utc=_NOW,
            message_id="m3",
            partition=0,
            offset=3,
        ),
    ]

    disp = await handler.handle_batch(msgs)
    assert disp.verdict_for(msgs[0]) is ConsumerVerdict.ACK
    assert disp.verdict_for(msgs[1]) is ConsumerVerdict.REJECT
    assert disp.verdict_for(msgs[2]) is ConsumerVerdict.ACK
    assert disp.verdict_for(msgs[3]) is ConsumerVerdict.ACK

    # Valid frame published to MDM Kafka, updated command + workflow_executions_index + audit tap
    assert len(pub.published) >= 1
    assert pub.published[0].topic == "INSTANTANEOUS_PROFILE"
    assert len(profile_repo.terminal_updates) == 1
    assert profile_repo.terminal_updates[0].status is ProfileReadCommandStatus.SUCCESS
    assert len(wf_index_repo.upserted) == 1
    assert wf_index_repo.upserted[0].task_queue == PROFILE_READ_STREAM_DIRECT_TASK_QUEUE
    assert wf_index_repo.upserted[0].workflow_type == WORKFLOW_INSTANTANEOUS_METER_KAFKA
    assert len(wf_link_repo.late) == 1

    # Zero JSONB inline on Kafka hot path; hot_ref stored on BOTH raw_event_audit & delivery_ledger
    assert raw_repo.saved[0].request_payload_json is None
    assert raw_repo.saved[0].payload_hot_ref is not None
    assert raw_repo.saved[1].quarantine_reason_code == "INVALID_CALLBACK_JSON"
    assert raw_repo.saved[1].remediation_hint is not None
    assert dlv_repo.recorded[0].payload_hot_ref == raw_repo.saved[0].payload_hot_ref

    # Compact tap into 1 RustFS .igb bundle, read back via COLD byte-range, then execute 1-Click Replay!
    storage = FileSystemObjectStorage(tmp_path)
    archiver = StreamAuditArchiverHandler(
        object_storage=storage,
        backfill_targets=(raw_repo, dlv_repo),
        clock=lambda: _NOW,
    )
    arch_consumer = InMemoryBatchConsumer(
        bus,
        source_uri=f"memory://{tap.topic}",
        group_id="arch",
        handler=archiver.handle_batch,
    )
    await arch_consumer.start()
    assert (await arch_consumer.consume_once()).unwrap() == 4
    att0 = raw_repo.cold_attachments[0]

    reader = TieredAuditPayloadReader(
        object_storage=storage, seek_reader=InMemoryMessageSeekReader(bus)
    )
    cold_raw = await reader.read_inbound_payload(
        inline_json=None,
        bronze_uri=att0.cold_ref.bundle_uri,
        bronze_byte_offset=att0.cold_ref.byte_offset,
        bronze_byte_length=att0.cold_ref.byte_length,
        bronze_codec=att0.cold_ref.codec.value,
        bronze_frame_sha256=att0.cold_ref.frame_sha256,
    )
    assert cold_raw.is_ok
    assert cold_raw.unwrap().read_source is PayloadReadSource.COLD_OBJECT_RANGE
    assert cold_raw.unwrap().payload_bytes == valid_payload

    # 1-Click Surgical Replay from archived COLD bytes via production Kafka callback handler
    wf_link_repo.outcomes["zonos:JOB-OK-1"] = WorkflowLinkBindOutcome(
        status=WorkflowLinkBindStatus.DUPLICATE_CALLBACK,
        link=ok_link,
    )
    replay_msg = ReceivedMessage(
        topic="hes.profile_read.responses",
        ack_token="0:99",
        key="MTR-1001",
        payload_bytes=cold_raw.unwrap().payload_bytes,
        headers={
            KAFKA_REPLAY_ID_HEADER: "rpl_001",
            KAFKA_TRACE_ID_HEADER: "ig_trc_replay_1",
        },
        timestamp_utc=_NOW,
        message_id="m_replay",
        partition=0,
        offset=99,
    )
    replay_disp = await handler.handle_batch([replay_msg])
    assert replay_disp.verdict_for(replay_msg) is ConsumerVerdict.ACK
    assert len(wf_link_repo.replays) == 1
    assert wf_link_repo.replays[0].link_kind is WorkflowLinkKind.REPLAY
    assert wf_link_repo.replays[0].child_workflow_id == "ig_trc_replay_1"


@pytest.mark.unit
@pytest.mark.asyncio
async def test_kafka_stream_nacks_entire_batch_when_outbound_mdm_kafka_down() -> None:
    batch, cmd, ok_link = _make_batch_and_cmd()
    ctx = SimpleNamespace(
        clock=lambda: _NOW,
        policy_repo=None,
        find_connection=lambda **_: _ok_none(),
        message_publisher=_FakePublisher(fail=True),
        stream_audit_tap=None,
        raw_event_repo=_FakeRawEventRepo(),
        delivery_ledger_repo=_FakeDeliveryRepo(),
        workflow_link_repo=_FakeWorkflowLinkRepo(
            {
                "zonos:JOB-OK-1": WorkflowLinkBindOutcome(
                    status=WorkflowLinkBindStatus.BOUND, link=ok_link
                )
            }
        ),
        workflow_index_repo=_FakeWorkflowIndexRepo(),
    )
    handler = ProfileReadKafkaCallbackHandler(
        ctx=ctx,  # type: ignore[arg-type]
        profile_repo=_FakeProfileRepo(batch, cmd),  # type: ignore[arg-type]
        meter_asset_repo=_FakeAssetRepo(),  # type: ignore[arg-type]
        obis_catalog_repo=None,
        callback_mappers=build_callback_mappers(),
    )
    msg = ReceivedMessage(
        topic="hes.profile_read.responses",
        ack_token="0:0",
        key="MTR-1001",
        payload_bytes=b'{"hesJobId":"JOB-OK-1","vendor":"zonos","envelopes":[]}',
        headers={},
        timestamp_utc=_NOW,
        message_id="m0",
        partition=0,
        offset=0,
    )
    disp = await handler.handle_batch([msg])
    assert disp.verdict_for(msg) is ConsumerVerdict.NACK


async def _ok_none() -> Result[None, DomainError]:
    return Result.ok(None)
