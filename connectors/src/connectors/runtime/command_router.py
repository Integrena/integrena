"""Protocol-dispatched outbound command router selecting REST or Kafka by ConnectionSpec."""

from __future__ import annotations

from types import MappingProxyType

from connections import (
    ConnectionProtocol,
    ConnectionRepositoryPort,
    ConnectionSpec,
    ConnectionStatus,
)
from connectors.runtime.command_contracts import (
    CommandRouterPort,
    WireCommandCancelOutcome,
    WireCommandCancelRequest,
    WireCommandDispatchOutcome,
    WireCommandDispatchRequest,
    WireCommandTransportPort,
)
from seedwork import DomainError, NotFoundError, Result, TransientError, ValidationError


class ConnectionRoutedCommandTransport(CommandRouterPort):
    """Routes outbound command/cancel requests to REST or Kafka by active ConnectionSpec."""

    def __init__(
        self,
        *,
        connection_repo: ConnectionRepositoryPort,
        rest_transport: WireCommandTransportPort,
        kafka_transport: WireCommandTransportPort | None = None,
        connection_category: str = "INTEGRATION",
    ) -> None:
        self._connections = connection_repo
        self._category = connection_category.strip().upper()
        self._transports: MappingProxyType[ConnectionProtocol, WireCommandTransportPort | None] = (
            MappingProxyType(
                {
                    ConnectionProtocol.REST: rest_transport,
                    ConnectionProtocol.KAFKA: kafka_transport,
                }
            )
        )

    async def _resolve_connection(
        self, *, vendor: str, connection_id: str | None
    ) -> Result[ConnectionSpec, DomainError]:
        if connection_id and connection_id.strip():
            conn = await self._connections.get_by_id(connection_id.strip())
            if conn is None or conn.status is not ConnectionStatus.ACTIVE:
                return Result.fail(
                    NotFoundError(
                        code="COMMAND_CONNECTION_NOT_FOUND",
                        message=(
                            f"Explicit {self._category} connection '{connection_id}' is missing or "
                            f"inactive for vendor '{vendor}'."
                        ),
                        remediation_hint=(
                            "Re-activate the bound connection or update target bindings."
                        ),
                    )
                )
            return Result.ok(conn)
        all_conns = await self._connections.list_connections()
        vendor_norm = vendor.strip().lower()
        conn = next(
            (
                c
                for c in all_conns
                if c.status is ConnectionStatus.ACTIVE
                and c.category == self._category
                and c.vendor.strip().lower() == vendor_norm
            ),
            None,
        )
        if conn is None:
            return Result.fail(
                NotFoundError(
                    code="COMMAND_CONNECTION_NOT_FOUND",
                    message=f"No active {self._category} connection found for vendor '{vendor}'.",
                    remediation_hint=(
                        "Configure an active REST or KAFKA connection for this vendor."
                    ),
                )
            )
        return Result.ok(conn)

    def _resolve_transport(
        self, conn: ConnectionSpec, *, operation_label: str
    ) -> Result[WireCommandTransportPort, DomainError]:
        if conn.protocol not in self._transports:
            return Result.fail(
                ValidationError(
                    code="UNSUPPORTED_COMMAND_PROTOCOL",
                    message=(
                        f"{self._category} connection '{conn.slug}' uses unsupported protocol "
                        f"'{conn.protocol.value}' for {operation_label}."
                    ),
                    remediation_hint="Use REST or KAFKA protocol on outbound command connections.",
                )
            )
        transport = self._transports[conn.protocol]
        if transport is None:
            return Result.fail(
                TransientError(
                    code="KAFKA_COMMAND_PUBLISHER_UNAVAILABLE",
                    message=f"Kafka publisher is not configured for connection '{conn.slug}'.",
                    remediation_hint="Wire MessagePublisherPort on worker dependencies.",
                )
            )
        return Result.ok(transport)

    async def dispatch_command(
        self, request: WireCommandDispatchRequest
    ) -> Result[WireCommandDispatchOutcome, DomainError]:
        conn_res = await self._resolve_connection(
            vendor=request.vendor, connection_id=request.connection_id
        )
        if conn_res.is_err:
            return Result.fail(conn_res.unwrap_err())
        conn = conn_res.unwrap()
        t_res = self._resolve_transport(conn, operation_label="command dispatch")
        if t_res.is_err:
            return Result.fail(t_res.unwrap_err())
        return await t_res.unwrap().dispatch_to_connection(connection=conn, request=request)

    async def cancel_command(
        self, request: WireCommandCancelRequest
    ) -> Result[WireCommandCancelOutcome, DomainError]:
        vendor = request.vendor.strip().lower()
        if not vendor:
            return Result.fail(
                ValidationError(
                    code="MISSING_COMMAND_VENDOR",
                    message=f"Command '{request.command_id}' has no assigned vendor to cancel.",
                    remediation_hint="Only cancel commands that were dispatched to a vendor.",
                )
            )
        conn_res = await self._resolve_connection(
            vendor=vendor, connection_id=request.connection_id
        )
        if conn_res.is_err:
            return Result.fail(conn_res.unwrap_err())
        conn = conn_res.unwrap()
        t_res = self._resolve_transport(conn, operation_label="command cancel")
        if t_res.is_err:
            return Result.fail(t_res.unwrap_err())
        return await t_res.unwrap().cancel_on_connection(connection=conn, request=request)


__all__ = ["CommandRouterPort", "ConnectionRoutedCommandTransport"]
