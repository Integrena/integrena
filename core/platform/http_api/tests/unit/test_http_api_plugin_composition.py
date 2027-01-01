"""Zero-mock unit tests for ApiModuleExtensions fail-closed composition."""

from __future__ import annotations

import pytest

from http_api import (
    ApiModuleExtensions,
    compose_api_module_extensions,
)
from replay import ReplayPreviewResponseDTO, ReplayStage
from seedwork import DomainError, JsonDict, Result


class _StubReplayProcessor:
    def __init__(self, stage: ReplayStage) -> None:
        self.stage = stage

    async def preview_replay(
        self,
        target_id: str,
        modified_payload: JsonDict | None = None,
    ) -> Result[ReplayPreviewResponseDTO, DomainError]:
        _ = (target_id, modified_payload)
        raise NotImplementedError

    async def replay_stage(
        self,
        target_id: str,
        new_trace_id: str,
        parent_trace_id: str,
        *,
        actor: str,
        reason: str,
        modified_payload: JsonDict | None = None,
        replay_id: str | None = None,
    ) -> Result[bool, DomainError]:
        _ = (target_id, new_trace_id, parent_trace_id, actor, reason, modified_payload, replay_id)
        raise NotImplementedError


@pytest.mark.unit
def test_compose_extensions_fails_closed_on_duplicate_replay_stage() -> None:
    ext_a = ApiModuleExtensions(replay_processors=(_StubReplayProcessor(ReplayStage.EGRESS),))
    ext_b = ApiModuleExtensions(replay_processors=(_StubReplayProcessor(ReplayStage.EGRESS),))
    with pytest.raises(ValueError, match="Duplicate replay processor"):
        compose_api_module_extensions([("alpha", ext_a), ("beta", ext_b)])


@pytest.mark.unit
def test_compose_extensions_fails_closed_on_duplicate_module_state_key() -> None:
    ext_a = ApiModuleExtensions(module_state={"shared": object()})
    ext_b = ApiModuleExtensions(module_state={"SHARED": object()})
    with pytest.raises(ValueError, match="Duplicate module_state key 'shared'"):
        compose_api_module_extensions([("alpha", ext_a), ("beta", ext_b)])


@pytest.mark.unit
def test_compose_extensions_rejects_duplicate_module_name() -> None:
    with pytest.raises(ValueError, match="Duplicate ApiModuleExtensions"):
        compose_api_module_extensions(
            [("alpha", ApiModuleExtensions()), ("ALPHA", ApiModuleExtensions())]
        )
