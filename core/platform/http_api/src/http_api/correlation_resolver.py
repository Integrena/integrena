"""Layer-1 webhook CommandCorrelationResolverPort backed by CorrelationRepositoryPort."""

from __future__ import annotations

from collections.abc import Iterable
from datetime import datetime

from correlation import CorrelationRepositoryPort
from http_api.extension_ports import CommandCorrelationResolverPort, CommandSignalTarget
from seedwork import DomainError, JsonDict, Result


class PlatformCommandCorrelationResolver(CommandCorrelationResolverPort):
    """Industry-agnostic webhook SIGNAL_WORKFLOW target resolver using CorrelationRepositoryPort."""

    def __init__(
        self,
        *,
        repository: CorrelationRepositoryPort,
        module_name: str | None = None,
        group_signal_names: Iterable[str] = (),
    ) -> None:
        self._repository = repository
        self._module_name = module_name.strip().lower() if module_name else None
        self._group_signal_names = frozenset(
            name.strip().lower() for name in group_signal_names if name.strip()
        )

    async def resolve_signal_targets(
        self,
        *,
        endpoint_slug: str,
        bound_connection_id: str | None,
        bound_vendor: str | None,
        signal_name: str,
        correlation_value: str,
    ) -> CommandSignalTarget:
        vendor_key = (
            bound_vendor.strip().lower()
            if bound_vendor and bound_vendor.strip()
            else endpoint_slug.strip().lower().replace("-", "_")
        )
        matched = await self._repository.find_by_key(
            correlation_key=correlation_value,
            module_name=self._module_name,
            connection_id=bound_connection_id,
            vendor=vendor_key if bound_connection_id is None else None,
        )
        if matched is None:
            matched = await self._repository.find_by_secondary_key(
                secondary_key=correlation_value,
                module_name=self._module_name,
                connection_id=bound_connection_id,
                vendor=vendor_key if bound_connection_id is None else None,
            )
        if matched is not None:
            return CommandSignalTarget(
                workflow_ids=(matched.workflow_id,),
                matched_command_id=matched.id,
            )
        if signal_name.strip().lower() in self._group_signal_names:
            active_matches = await self._repository.list_active_by_group_key(
                group_key=correlation_value,
                module_name=self._module_name,
            )
            unique_wf_ids = tuple(dict.fromkeys(m.workflow_id for m in active_matches))
            return CommandSignalTarget(workflow_ids=unique_wf_ids, matched_command_id=None)
        return CommandSignalTarget()

    async def record_late_response(
        self,
        *,
        matched_command_id: str,
        raw_event_id: str,
        correlation_id: str,
        received_at_utc: datetime,
        bronze_uri: str | None,
        parsed_payload: JsonDict | None,
    ) -> Result[bool, DomainError]:
        late_payload: JsonDict = {
            "raw_event_id": raw_event_id,
            "correlation_id": correlation_id,
            "bronze_uri": bronze_uri,
            "payload": parsed_payload,
        }
        return await self._repository.record_late_signal(
            correlation_id=matched_command_id,
            payload=late_payload,
            received_at_utc=received_at_utc,
        )


__all__ = ["PlatformCommandCorrelationResolver"]
