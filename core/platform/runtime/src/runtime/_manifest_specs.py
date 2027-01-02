"""Declarative stream trigger and activity registration specs for ModuleManifest."""

from __future__ import annotations

import re
from collections.abc import Sequence
from dataclasses import dataclass

from seedwork import CallableRef
from temporal.contracts import StreamDispatchMode, WorkflowTaskQueue

_TRIGGER_NAME_RE = re.compile(r"\A[a-z][a-z0-9_]{1,63}\Z")
_MAX_TOPIC_OR_GROUP_LEN = 249


def _validate_non_empty_bounded(value: str, *, field_name: str) -> str:
    if not isinstance(value, str):
        raise TypeError(f"{field_name} must be a string, got {type(value).__name__}")
    cleaned = value.strip()
    if not cleaned or len(cleaned) > _MAX_TOPIC_OR_GROUP_LEN:
        raise ValueError(
            f"{field_name} must be between 1 and {_MAX_TOPIC_OR_GROUP_LEN} non-whitespace chars."
        )
    return cleaned


@dataclass(frozen=True)
class StreamTriggerSpec:
    """Declarative Pub/Sub stream binding declared on a ``ModuleManifest``."""

    trigger_name: str
    topic: str
    consumer_group: str
    workflow_type_name: str | None = None
    task_queue: WorkflowTaskQueue | None = None
    dispatch_mode: StreamDispatchMode = StreamDispatchMode.EXECUTE_SYNC
    direct_handler_factory: CallableRef | None = None
    inbound_handler_key: str | None = None
    max_batch_size: int = 1000
    max_batch_wait_ms: int = 200
    max_batch_bytes: int | None = None
    signal_name: str | None = None
    correlation_key_path: str | None = None
    fallback_correlation_key_paths: tuple[str, ...] = ()
    vendor_key_path: str | None = None

    def __post_init__(self) -> None:
        normalized_name = self.trigger_name.strip().lower()
        if _TRIGGER_NAME_RE.fullmatch(normalized_name) is None:
            raise ValueError(
                f"Invalid stream trigger_name '{self.trigger_name}': "
                "must match [a-z][a-z0-9_]{1,63}."
            )
        clean_topic = _validate_non_empty_bounded(self.topic, field_name="topic")
        clean_group = _validate_non_empty_bounded(self.consumer_group, field_name="consumer_group")
        if not isinstance(self.dispatch_mode, StreamDispatchMode):
            raise TypeError(
                f"dispatch_mode must be a StreamDispatchMode, got {type(self.dispatch_mode).__name__}"
            )
        if isinstance(self.max_batch_size, bool) or self.max_batch_size < 1:
            raise ValueError("max_batch_size must be an integer >= 1.")
        if isinstance(self.max_batch_wait_ms, bool) or self.max_batch_wait_ms < 1:
            raise ValueError("max_batch_wait_ms must be an integer >= 1.")
        if self.max_batch_bytes is not None and (
            isinstance(self.max_batch_bytes, bool) or self.max_batch_bytes < 1
        ):
            raise ValueError("max_batch_bytes must be an integer >= 1 when provided.")

        clean_wf: str | None = None
        clean_inbound_key: str | None = None
        if self.dispatch_mode is StreamDispatchMode.DIRECT_INGEST:
            if self.workflow_type_name is not None or self.task_queue is not None:
                raise ValueError(
                    "workflow_type_name and task_queue must be None when dispatch_mode is DIRECT_INGEST."
                )
            has_factory = self.direct_handler_factory is not None
            has_inbound_key = self.inbound_handler_key is not None
            if has_factory == has_inbound_key:
                raise ValueError(
                    "Exactly one of direct_handler_factory or inbound_handler_key must be set "
                    "when dispatch_mode is DIRECT_INGEST."
                )
            if has_factory and not isinstance(self.direct_handler_factory, CallableRef):
                raise ValueError(
                    "direct_handler_factory must be a CallableRef when dispatch_mode is DIRECT_INGEST."
                )
            if has_inbound_key and self.inbound_handler_key is not None:
                clean_inbound_key = _validate_non_empty_bounded(
                    self.inbound_handler_key, field_name="inbound_handler_key"
                )
        else:
            if self.direct_handler_factory is not None or self.inbound_handler_key is not None:
                raise ValueError(
                    "direct_handler_factory and inbound_handler_key are only valid when "
                    "dispatch_mode is DIRECT_INGEST."
                )
            if self.workflow_type_name is None:
                raise ValueError("workflow_type_name is required for Temporal stream triggers.")
            clean_wf = _validate_non_empty_bounded(
                self.workflow_type_name, field_name="workflow_type_name"
            )
            if not isinstance(self.task_queue, WorkflowTaskQueue):
                raise TypeError(
                    f"task_queue must be a WorkflowTaskQueue, got {type(self.task_queue).__name__}"
                )

        clean_signal: str | None = None
        clean_corr_path: str | None = None
        clean_fallbacks: tuple[str, ...] = ()
        clean_vendor_path: str | None = None
        if self.dispatch_mode is StreamDispatchMode.SIGNAL_WORKFLOW:
            if (
                self.signal_name is None
                or not isinstance(self.signal_name, str)
                or not self.signal_name.strip()
            ):
                raise ValueError(
                    "signal_name must be a non-empty string when dispatch_mode is SIGNAL_WORKFLOW."
                )
            if (
                self.correlation_key_path is None
                or not isinstance(self.correlation_key_path, str)
                or not self.correlation_key_path.strip()
            ):
                raise ValueError(
                    "correlation_key_path must be a non-empty string when dispatch_mode is SIGNAL_WORKFLOW."
                )
            clean_signal = _validate_non_empty_bounded(self.signal_name, field_name="signal_name")
            clean_corr_path = _validate_non_empty_bounded(
                self.correlation_key_path, field_name="correlation_key_path"
            )
            if isinstance(
                self.fallback_correlation_key_paths, (str, bytes, bytearray)
            ) or not isinstance(self.fallback_correlation_key_paths, Sequence):
                raise TypeError(
                    "fallback_correlation_key_paths must be a Sequence of field path strings, "
                    f"got {type(self.fallback_correlation_key_paths).__name__}"
                )
            clean_fallbacks = tuple(
                _validate_non_empty_bounded(p, field_name="fallback_correlation_key_paths")
                for p in self.fallback_correlation_key_paths
            )
            if self.vendor_key_path is not None:
                clean_vendor_path = _validate_non_empty_bounded(
                    self.vendor_key_path, field_name="vendor_key_path"
                )
        elif (
            self.signal_name is not None
            or self.correlation_key_path is not None
            or self.fallback_correlation_key_paths
            or self.vendor_key_path is not None
        ):
            raise ValueError(
                "signal_name, correlation_key_path, fallback_correlation_key_paths, and "
                "vendor_key_path are only valid when dispatch_mode is SIGNAL_WORKFLOW."
            )

        object.__setattr__(self, "trigger_name", normalized_name)
        object.__setattr__(self, "topic", clean_topic)
        object.__setattr__(self, "consumer_group", clean_group)
        object.__setattr__(self, "workflow_type_name", clean_wf)
        object.__setattr__(self, "inbound_handler_key", clean_inbound_key)
        object.__setattr__(self, "signal_name", clean_signal)
        object.__setattr__(self, "correlation_key_path", clean_corr_path)
        object.__setattr__(self, "fallback_correlation_key_paths", clean_fallbacks)
        object.__setattr__(self, "vendor_key_path", clean_vendor_path)


@dataclass(frozen=True)
class ActivityRegistrationSpec:
    """Declarative lazy binding for a use-case Temporal activity factory (zero worker imports)."""

    factory: CallableRef
    name: str | None = None

    def __post_init__(self) -> None:
        if not isinstance(self.factory, CallableRef):
            raise TypeError(
                "ActivityRegistrationSpec.factory must be a CallableRef, "
                f"got {type(self.factory).__name__}"
            )
        if self.name is not None:
            clean = self.name.strip()
            if not clean:
                raise ValueError("ActivityRegistrationSpec.name cannot be blank when provided.")
            object.__setattr__(self, "name", clean)


@dataclass(frozen=True)
class InboundHandlerSpec:
    """Declarative binding registering a Solution inbound handler across Platform Ingress."""

    handler_key: str
    factory: CallableRef
    stream_trigger_name: str | None = None
    stream_topic: str | None = None
    stream_consumer_group: str | None = None
    max_batch_size: int = 1000
    max_batch_wait_ms: int = 200
    max_batch_bytes: int | None = None

    def __post_init__(self) -> None:
        clean_key = _validate_non_empty_bounded(self.handler_key, field_name="handler_key")
        if not isinstance(self.factory, CallableRef):
            raise TypeError(
                f"InboundHandlerSpec.factory must be a CallableRef, got {type(self.factory).__name__}"
            )
        stream_fields = (self.stream_trigger_name, self.stream_topic, self.stream_consumer_group)
        if any(f is not None for f in stream_fields) and not all(
            f is not None for f in stream_fields
        ):
            raise ValueError(
                "InboundHandlerSpec stream_trigger_name, stream_topic, and stream_consumer_group "
                "must either all be set or all be None."
            )
        object.__setattr__(self, "handler_key", clean_key)
        if self.stream_trigger_name is not None:
            norm_trigger = self.stream_trigger_name.strip().lower()
            if _TRIGGER_NAME_RE.fullmatch(norm_trigger) is None:
                raise ValueError(f"Invalid stream_trigger_name '{self.stream_trigger_name}'.")
            object.__setattr__(self, "stream_trigger_name", norm_trigger)
        if self.stream_topic is not None:
            object.__setattr__(
                self,
                "stream_topic",
                _validate_non_empty_bounded(self.stream_topic, field_name="stream_topic"),
            )
        if self.stream_consumer_group is not None:
            object.__setattr__(
                self,
                "stream_consumer_group",
                _validate_non_empty_bounded(
                    self.stream_consumer_group, field_name="stream_consumer_group"
                ),
            )


@dataclass(frozen=True)
class CorrelationExpirySpec:
    """Declarative binding registering a Solution hook for expired WorkflowLink sweeps."""

    module_name: str
    factory: CallableRef

    def __post_init__(self) -> None:
        clean_mod = _validate_non_empty_bounded(self.module_name, field_name="module_name").lower()
        if not isinstance(self.factory, CallableRef):
            raise TypeError(
                "CorrelationExpirySpec.factory must be a CallableRef, "
                f"got {type(self.factory).__name__}"
            )
        object.__setattr__(self, "module_name", clean_mod)


__all__ = [
    "ActivityRegistrationSpec",
    "CorrelationExpirySpec",
    "InboundHandlerSpec",
    "StreamTriggerSpec",
]
