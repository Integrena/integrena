"""Open-Closed ERP/CIS connector registry for Energy sync and replay workflows."""

from __future__ import annotations

from collections.abc import Sequence

from connectors.runtime.outbound import KeyedAdapterRegistry
from energy.data.erp.ports import ErpConnectorPort
from energy.domain.models import TargetSystem
from seedwork import DomainError, Result


class ErpConnectorRegistry:
    """Extensible registry mapping ERP/CIS/FSM target_system keys to ErpConnectorPort adapters."""

    def __init__(self, connectors: Sequence[ErpConnectorPort] = ()) -> None:
        self._inner = KeyedAdapterRegistry[ErpConnectorPort](
            adapters=connectors,
            key_fn=lambda c: c.target_system,
            entity_label="ERP connector",
            key_attr_name="target_system",
            registry_name="ErpConnectorRegistry",
            invalid_key_code="INVALID_ERP_SYSTEM_KEY",
            duplicate_key_code="DUPLICATE_ERP_SYSTEM_KEY",
            unsupported_key_code="UNSUPPORTED_TARGET_SYSTEM",
        )

    def register(self, connector: ErpConnectorPort) -> Result[None, DomainError]:
        return self._inner.register(connector)

    def register_or_replace(self, connector: ErpConnectorPort) -> Result[None, DomainError]:
        return self._inner.register_or_replace(connector)

    def resolve(self, target_system: TargetSystem | str) -> Result[ErpConnectorPort, DomainError]:
        return self._inner.resolve(target_system)

    @property
    def registered_systems(self) -> tuple[str, ...]:
        return self._inner.registered_keys


__all__ = ["ErpConnectorRegistry"]
