"""Itron OpenWay HES outbound MultiSpeak SOAP entity operations."""

from __future__ import annotations

from datetime import UTC, datetime

from connectors.runtime.outbound import (
    DeviceControlCommand,
    HesDispatchAck,
    HesSliceDispatchSpec,
    to_delivery_failure,
)
from delivery_ledger import (
    DeliveryExecutionRequest,
    DeliveryExecutorPort,
    DeliveryTransport,
    DeliveryTransportFailure,
    DeliveryTransportOutcome,
)
from http_client import SoapClientPort, SoapElement
from http_client.response_parsing import validate_endpoint_url_format
from http_client.soap import build_soap_envelope_bytes, inspect_soap_vendor_body
from security import scrub_xml_secrets
from seedwork import DomainError, JsonDict, Result

_MULTISPEAK_MR_NS = "http://www.multispeak.org/Version_4.1_Release"
_MULTISPEAK_ERROR_TAGS: frozenset[str] = frozenset({"errorobject", "errorstring", "error"})
_MULTISPEAK_ACK_TAGS: tuple[str, ...] = (
    "transactionID",
    "objectID",
    "requestID",
    "jobID",
    "responseCode",
)
_MULTISPEAK_CUSTOM_HEADERS: tuple[SoapElement, ...] = (
    SoapElement(
        tag="MultiSpeakMsgHeader",
        attributes=(("Version", "4.1"), ("AppName", "IntegrenaCore")),
    ),
)


class ItronOpenWayHesConnector:
    """Stateless MultiSpeak SOAP + WS-Security connector for Itron OpenWay / Riva."""

    def __init__(
        self,
        *,
        endpoint_url: str,
        soap_client: SoapClientPort,
        delivery_executor: DeliveryExecutorPort,
    ) -> None:
        self._endpoint_url = validate_endpoint_url_format(endpoint_url, field_name="endpoint_url")
        self._soap = soap_client
        self._delivery = delivery_executor

    @property
    def vendor_key(self) -> str:
        return "itron"

    async def _execute_multispeak_operation(
        self,
        *,
        operation_name: str,
        body_elements: tuple[SoapElement, ...],
        req_json: JsonDict,
        idempotency_key: str,
        correlation_id: str,
        record_count: int,
        entity_type: str | None = None,
        entity_id: str | None = None,
        contains_pii: bool = True,
        fallback_ack_id: str | None = None,
    ) -> Result[HesDispatchAck, DomainError]:
        resolved_fallback_ack = (
            fallback_ack_id or f"{self.vendor_key}:{entity_id or idempotency_key}"
        )
        canonical_xml_res = build_soap_envelope_bytes(
            service_namespace=_MULTISPEAK_MR_NS,
            operation_name=operation_name,
            body_elements=body_elements,
            custom_headers=_MULTISPEAK_CUSTOM_HEADERS,
            soap_version=self._soap.soap_version,
        )
        if canonical_xml_res.is_err:
            return Result.fail(canonical_xml_res.unwrap_err())
        canonical_xml_bytes = canonical_xml_res.unwrap()

        soap_headers: dict[str, str] = {
            "Idempotency-Key": idempotency_key,
            "X-Correlation-Id": correlation_id,
        }

        async def _send() -> Result[DeliveryTransportOutcome, DeliveryTransportFailure]:
            res = await self._soap.invoke_detailed(
                endpoint_url=self._endpoint_url,
                service_namespace=_MULTISPEAK_MR_NS,
                operation_name=operation_name,
                body_elements=body_elements,
                custom_headers=_MULTISPEAK_CUSTOM_HEADERS,
                soap_action=f"{_MULTISPEAK_MR_NS}/{operation_name}",
                extra_headers=soap_headers,
            )
            if res.is_err:
                return Result.fail(to_delivery_failure(res.unwrap_err()))
            soap_resp = res.unwrap()
            scrubbed_body = scrub_xml_secrets(soap_resp.body_xml)
            ack_res = inspect_soap_vendor_body(
                soap_resp.body_xml,
                error_tag_names=_MULTISPEAK_ERROR_TAGS,
                ack_id_tag_names=_MULTISPEAK_ACK_TAGS,
                vendor_error_code="HES_ITRON_MULTISPEAK_ERROR",
                fallback_ack_id=resolved_fallback_ack,
            )
            if ack_res.is_err:
                return Result.fail(
                    DeliveryTransportFailure(
                        error=ack_res.unwrap_err(),
                        http_status_code=soap_resp.status_code,
                        response_payload_json={"soap_body_xml": scrubbed_body},
                        is_retryable=False,
                    )
                )
            return Result.ok(
                DeliveryTransportOutcome(
                    http_status_code=soap_resp.status_code,
                    external_ack_id=ack_res.unwrap(),
                    response_payload_json={"soap_body_xml": scrubbed_body},
                )
            )

        receipt_res = await self._delivery.execute(
            DeliveryExecutionRequest(
                idempotency_key=idempotency_key,
                target_system=self.vendor_key,
                transport=DeliveryTransport.SOAP,
                entity_type=entity_type,
                entity_id=entity_id,
                contains_pii=contains_pii,
                correlation_id=correlation_id,
                record_count=record_count,
                payload_bytes=canonical_xml_bytes,
                request_payload_json=req_json,
                payload_extension="json",
            ),
            _send,
        )
        if receipt_res.is_err:
            return Result.fail(receipt_res.unwrap_err())
        receipt = receipt_res.unwrap()
        return Result.ok(
            HesDispatchAck(
                vendor_key=self.vendor_key,
                external_request_id=receipt.external_ack_id or resolved_fallback_ack,
                accepted_at_utc=receipt.delivered_at_utc or datetime.now(UTC),
                http_status_code=receipt.http_status_code or 200,
                delivery_ledger_id=receipt.delivery_ledger_id,
                was_idempotent_replay=receipt.was_idempotent_replay,
            )
        )

    async def dispatch_interval_extract(
        self,
        slice_spec: HesSliceDispatchSpec,
    ) -> Result[HesDispatchAck, DomainError]:
        idem = (
            slice_spec.idempotency_key or ""
        ).strip() or f"hes:{self.vendor_key}:{slice_spec.slice_id}"
        meter_children = tuple(
            SoapElement(tag="meterID", text=serial) for serial in slice_spec.meter_serials
        )
        body_elements: tuple[SoapElement, ...] = (
            SoapElement(tag="transactionID", text=slice_spec.correlation_id),
            SoapElement(tag="sliceID", text=slice_spec.slice_id),
            SoapElement(tag="endpointKey", text=slice_spec.hes_endpoint_key),
            SoapElement(tag="meterIDs", children=meter_children),
            SoapElement(tag="startTime", text=slice_spec.range_start_utc.isoformat()),
            SoapElement(tag="endTime", text=slice_spec.range_end_utc.isoformat()),
            *(
                (SoapElement(tag="responseURL", text=slice_spec.callback_url),)
                if slice_spec.callback_url
                else ()
            ),
        )
        req_json: JsonDict = {
            "operation": "InitiateMeterReadByMeterIDs",
            "namespace": _MULTISPEAK_MR_NS,
            "transactionID": slice_spec.correlation_id,
            "sliceID": slice_spec.slice_id,
            "endpointKey": slice_spec.hes_endpoint_key,
            "meterIDs": list(slice_spec.meter_serials),
            "startTime": slice_spec.range_start_utc.isoformat(),
            "endTime": slice_spec.range_end_utc.isoformat(),
            "responseURL": slice_spec.callback_url,
        }
        return await self._execute_multispeak_operation(
            operation_name="InitiateMeterReadByMeterIDs",
            body_elements=body_elements,
            req_json=req_json,
            idempotency_key=idem,
            entity_type=slice_spec.entity_type,
            entity_id=slice_spec.slice_id if slice_spec.entity_type else None,
            contains_pii=slice_spec.contains_pii,
            fallback_ack_id=f"{self.vendor_key}:{slice_spec.slice_id}",
            correlation_id=slice_spec.correlation_id,
            record_count=len(slice_spec.meter_serials),
        )

    async def send_device_command(
        self,
        command: DeviceControlCommand,
    ) -> Result[HesDispatchAck, DomainError]:
        idem = (
            command.idempotency_key or ""
        ).strip() or f"cmd:{self.vendor_key}:{command.command_id}"
        body_elements: tuple[SoapElement, ...] = (
            SoapElement(tag="transactionID", text=command.correlation_id),
            SoapElement(tag="commandID", text=command.command_id),
            SoapElement(tag="meterID", text=command.meter_serial),
            SoapElement(tag="deviceID", text=command.hes_device_id),
            SoapElement(tag="connectDisconnectAction", text=str(command.command_type)),
            SoapElement(tag="requestedAtUtc", text=command.requested_at_utc.isoformat()),
            SoapElement(tag="reason", text=command.reason),
        )
        req_json: JsonDict = {
            "operation": "InitiateConnectDisconnect",
            "namespace": _MULTISPEAK_MR_NS,
            "transactionID": command.correlation_id,
            "commandID": command.command_id,
            "meterID": command.meter_serial,
            "deviceID": command.hes_device_id,
            "connectDisconnectAction": str(command.command_type),
            "requestedAtUtc": command.requested_at_utc.isoformat(),
            "reason": command.reason,
        }
        return await self._execute_multispeak_operation(
            operation_name="InitiateConnectDisconnect",
            body_elements=body_elements,
            req_json=req_json,
            idempotency_key=idem,
            entity_type=command.entity_type,
            entity_id=command.command_id if command.entity_type else None,
            contains_pii=command.contains_pii,
            fallback_ack_id=f"{self.vendor_key}:{command.command_id}",
            correlation_id=command.correlation_id,
            record_count=1,
        )


__all__ = ["ItronOpenWayHesConnector"]
