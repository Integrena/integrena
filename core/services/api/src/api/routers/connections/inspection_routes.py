"""FastAPI routes for native broker topic and file-drop path inspection."""

from __future__ import annotations

from datetime import datetime
from typing import Annotated

from fastapi import APIRouter, Depends, Request
from pydantic import BaseModel, Field

from api.application.connections import (
    InspectConnectionPathsCommand,
    InspectConnectionPathsUseCase,
    InspectConnectionTopicsCommand,
    InspectConnectionTopicsUseCase,
)
from api.ports import AuthenticatedOperator, resolve_module_catalog
from api.runtime import get_api_runtime
from authz import PlatformCapability
from http_api import RequireCapability, raise_http_for_domain_error

router = APIRouter(prefix="/api/v1/connections", tags=["connections"])


class InspectTopicsRequest(BaseModel):
    peek_topic: str | None = Field(default=None, max_length=249)
    peek_limit: int = Field(default=0, ge=0, le=5)


class InspectedTopicResponse(BaseModel):
    topic: str
    partition_count: int


class InspectedMessageSampleResponse(BaseModel):
    topic: str
    partition: int
    offset: int
    key: str | None = None
    payload_preview: str
    timestamp_utc: datetime | None = None
    truncated: bool = False


class InspectTopicsResponse(BaseModel):
    connection_id: str
    topics: list[InspectedTopicResponse] = Field(default_factory=list)
    samples: list[InspectedMessageSampleResponse] = Field(default_factory=list)


class InspectPathsRequest(BaseModel):
    directory: str = Field(default="", max_length=512)
    glob_pattern: str = Field(default="*", max_length=128)


class InspectedPathEntryResponse(BaseModel):
    path: str
    name: str
    size_bytes: int
    modified_at_utc: datetime | None = None
    is_directory: bool
    matches_glob: bool


class InspectPathsResponse(BaseModel):
    connection_id: str
    directory: str
    glob_pattern: str
    matched_count: int
    entries: list[InspectedPathEntryResponse] = Field(default_factory=list)


@router.post("/{connection_id}/inspect/topics", response_model=InspectTopicsResponse)
async def inspect_connection_topics(
    request: Request,
    connection_id: str,
    operator: Annotated[
        AuthenticatedOperator,
        Depends(
            RequireCapability(
                PlatformCapability.OPS_OPERATOR,
                resource_type="connection",
                resource_id_param="connection_id",
            )
        ),
    ],
    body: InspectTopicsRequest | None = None,
) -> InspectTopicsResponse:
    runtime = get_api_runtime(request)
    bundle = resolve_module_catalog(runtime)
    req = body or InspectTopicsRequest()
    res = await InspectConnectionTopicsUseCase(
        connection_repo=runtime.connection_repo,
        topic_inspector=runtime.topic_inspector,
        ops_store=runtime.platform_ops_store,
        discovery_catalog=bundle.discovery_catalog,
    ).execute(
        InspectConnectionTopicsCommand(
            connection_id=connection_id,
            peek_topic=req.peek_topic,
            peek_limit=req.peek_limit,
        ),
        operator=operator,
    )
    if res.is_err:
        raise_http_for_domain_error(res.unwrap_err())
    outcome = res.unwrap()
    return InspectTopicsResponse(
        connection_id=connection_id,
        topics=[
            InspectedTopicResponse(
                topic=t.topic,
                partition_count=t.partition_count,
            )
            for t in outcome.topics
        ],
        samples=[
            InspectedMessageSampleResponse(
                topic=s.topic,
                partition=s.partition,
                offset=s.offset,
                key=s.key,
                payload_preview=s.payload_preview,
                timestamp_utc=s.timestamp_utc,
                truncated=s.truncated,
            )
            for s in outcome.samples
        ],
    )


@router.post("/{connection_id}/inspect/paths", response_model=InspectPathsResponse)
async def inspect_connection_paths(
    request: Request,
    connection_id: str,
    _operator: Annotated[
        AuthenticatedOperator,
        Depends(
            RequireCapability(
                PlatformCapability.OPS_OPERATOR,
                resource_type="connection",
                resource_id_param="connection_id",
            )
        ),
    ],
    body: InspectPathsRequest | None = None,
) -> InspectPathsResponse:
    runtime = get_api_runtime(request)
    bundle = resolve_module_catalog(runtime)
    req = body or InspectPathsRequest()
    res = await InspectConnectionPathsUseCase(
        connection_repo=runtime.connection_repo,
        path_inspector=runtime.path_inspector,
        discovery_catalog=bundle.discovery_catalog,
    ).execute(
        InspectConnectionPathsCommand(
            connection_id=connection_id,
            directory=req.directory,
            filename_glob=req.glob_pattern,
        )
    )
    if res.is_err:
        raise_http_for_domain_error(res.unwrap_err())
    outcome = res.unwrap()
    return InspectPathsResponse(
        connection_id=connection_id,
        directory=outcome.directory,
        glob_pattern=outcome.glob_pattern,
        matched_count=outcome.matched_count,
        entries=[
            InspectedPathEntryResponse(
                path=entry.path,
                name=entry.name,
                size_bytes=entry.size_bytes,
                modified_at_utc=entry.modified_at_utc,
                is_directory=entry.is_directory,
                matches_glob=entry.matches_glob,
            )
            for entry in outcome.entries
        ],
    )
