"""Low-latency Utility OMS REST connector client."""

from __future__ import annotations

from types import MappingProxyType

from connectors.contracts import ConnectorClientPort
from connectors.runtime.context import ConnectorClientBuildContext
from connectors.runtime.oms_delivery import DEFAULT_OMS_INCIDENTS_PATH, DEFAULT_OMS_TARGET_SYSTEM
from connectors.runtime.rest_client import RestProtocolConnectorClient
from seedwork import DomainError, Result

UTILITY_OMS_VENDOR = DEFAULT_OMS_TARGET_SYSTEM
OMS_INCIDENTS_PATH = DEFAULT_OMS_INCIDENTS_PATH

_OMS_OPERATIONS = MappingProxyType(
    {
        "publish_incidents": OMS_INCIDENTS_PATH,
        "publish_outages": OMS_INCIDENTS_PATH,
    }
)


def build_client(ctx: ConnectorClientBuildContext) -> Result[ConnectorClientPort, DomainError]:
    """Factory referenced by ``connectors.apps.utility_oms.manifest``."""
    return Result.ok(
        RestProtocolConnectorClient(
            vendor=UTILITY_OMS_VENDOR,
            ctx=ctx,
            operation_paths=_OMS_OPERATIONS,
            default_operation_prefix="/oms/v1",
            batch_path=OMS_INCIDENTS_PATH,
        )
    )


__all__ = ["OMS_INCIDENTS_PATH", "UTILITY_OMS_VENDOR", "build_client"]
