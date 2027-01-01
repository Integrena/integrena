"""Protocol-dispatched HES wire command router selecting REST or Kafka by ConnectionSpec."""

from __future__ import annotations

from types import MappingProxyType

from connections import (
    ConnectionProtocol,
    ConnectionRepositoryPort,
    ConnectionSpec,
    ConnectionStatus,
)
from connectors.runtime._hes_command_contracts import (
    HesWireCommandCancelOutcome,
    HesWireCommandCancelRequest,
    HesWireCommandDispatchOutcome,
    HesWireCommandDispatchRequest,
    HesWireTransportPort,
)
from seedwork import DomainError, NotFoundError, Result, TransientError, ValidationError


class ConnectionRoutedHesCommandTransport:
    """Routes HES device command/cancel requests to REST or Kafka by active ConnectionSpec."""

    def __init__(
        self,
        *,
        connection_repo: ConnectionRepositoryPort,
        rest_transport: HesWireTransportPort,
        kafka_transport: HesWireTransportPort | None = None,
        hes_category: str = "HES",
    ) -> None:
        self._connections = connection_repo
        self._hes_category = hes_category.strip().upper()
        self._transports: MappingProxyType[ConnectionProtocol, HesWireTransportPort | None] = (
            MappingProxyType(
                {
                    ConnectionProtocol.REST: rest_transport,
                    ConnectionProtocol.KAFKA: kafka_transport,
                }
            )
        )

    async def _resolve_connection(
        self, *, hes_vendor: str, hes_connection_id: str | None
    ) -> Result[ConnectionSpec, DomainError]:
        if hes_connection_id and hes_connection_id.strip():
            conn = await self._connections.get_by_id(hes_connection_id.strip())
            if conn is None or conn.status is not ConnectionStatus.ACTIVE:
                return Result.fail(
                    NotFoundError(
                        code="HES_CONNECTION_NOT_FOUND",
                        message=(
                            f"Explicit HES connection '{hes_connection_id}' is missing or inactive "
                            f"for vendor '{hes_vendor}'."
                        ),
                        remediation_hint=(
                            "Re-activate the bound HES connection or update meter bindings."
                        ),
                    )
                )
            return Result.ok(conn)
        all_conns = await self._connections.list_connections()
        vendor_norm = hes_vendor.strip().lower()
        conn = next(
            (
                c
                for c in all_conns
                if c.status is ConnectionStatus.ACTIVE
                and c.category == self._hes_category
                and c.vendor.strip().lower() == vendor_norm
            ),
            None,
        )
        if conn is None:
            return Result.fail(
                NotFoundError(
                    code="HES_CONNECTION_NOT_FOUND",
                    message=f"No active HES connection found for vendor '{hes_vendor}'.",
                    remediation_hint=(
                        "Configure an active REST or KAFKA connection for this HES vendor."
                    ),
                )
            )
        return Result.ok(conn)

    def _resolve_transport(
        self, conn: ConnectionSpec, *, operation_label: str
    ) -> Result[HesWireTransportPort, DomainError]:
        if conn.protocol not in self._transports:
            return Result.fail(
                ValidationError(
                    code="UNSUPPORTED_HES_COMMAND_PROTOCOL",
                    message=(
                        f"HES connection '{conn.slug}' uses unsupported protocol "
                        f"'{conn.protocol.value}' for {operation_label}."
                    ),
                    remediation_hint="Use REST or KAFKA protocol on HES connections.",
                )
            )
        transport = self._transports[conn.protocol]
        if transport is None:
            return Result.fail(
                TransientError(
                    code="KAFKA_HES_PUBLISHER_UNAVAILABLE",
                    message=f"Kafka publisher is not configured for HES '{conn.slug}'.",
                    remediation_hint="Wire MessagePublisherPort on worker dependencies.",
                )
            )
        return Result.ok(transport)

    async def dispatch_command(
        self, request: HesWireCommandDispatchRequest
    ) -> Result[HesWireCommandDispatchOutcome, DomainError]:
        conn_res = await self._resolve_connection(
            hes_vendor=request.hes_vendor, hes_connection_id=request.hes_connection_id
        )
        if conn_res.is_err:
            return Result.fail(conn_res.unwrap_err())
        conn = conn_res.unwrap()
        t_res = self._resolve_transport(conn, operation_label="device commands")
        if t_res.is_err:
            return Result.fail(t_res.unwrap_err())
        return await t_res.unwrap().dispatch_to_connection(connection=conn, request=request)

    async def cancel_command(
        self, request: HesWireCommandCancelRequest
    ) -> Result[HesWireCommandCancelOutcome, DomainError]:
        hes_vendor = request.hes_vendor.strip().lower()
        if not hes_vendor:
            return Result.fail(
                ValidationError(
                    code="MISSING_HES_VENDOR",
                    message=f"Command '{request.command_id}' has no assigned hes_vendor to cancel.",
                    remediation_hint="Only cancel commands that were dispatched to a vendor HES.",
                )
            )
        conn_res = await self._resolve_connection(
            hes_vendor=hes_vendor, hes_connection_id=request.hes_connection_id
        )
        if conn_res.is_err:
            return Result.fail(conn_res.unwrap_err())
        conn = conn_res.unwrap()
        t_res = self._resolve_transport(conn, operation_label="command cancel")
        if t_res.is_err:
            return Result.fail(t_res.unwrap_err())
        return await t_res.unwrap().cancel_on_connection(connection=conn, request=request)


__all__ = ["ConnectionRoutedHesCommandTransport"]
