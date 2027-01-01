"""SAP IS-U OData ServiceOrder, WorkOrder, and Device receiver routes."""

from __future__ import annotations

from fastapi import FastAPI, Header, Request
from fastapi.responses import JSONResponse, Response

from gridtwin.systems.cis.sap_isu.state import (
    SapEntityRecord,
    SapIsuSimulatorState,
    decode_odata_key,
    format_odata_entity_id,
)
from gridtwin.systems.common.http_parsing import (
    IDEMPOTENCY_KEY_HEADER,
    evaluate_rest_chaos_response,
    parse_json_object,
)


def attach_sap_odata_routes(app: FastAPI, *, state: SapIsuSimulatorState) -> None:
    """Attach SAP IS-U OData POST/PATCH endpoints for ServiceOrders, WorkOrders, and Devices."""

    async def _handle_sap_create(
        *,
        request: Request,
        entity_set: str,
        id_field: str,
        prefix: str,
        odata_base_path: str,
        idempotency_key: str,
    ) -> Response:
        auth_err = state.oauth.check_request(request)
        if auth_err is not None:
            return auth_err
        fault = evaluate_rest_chaos_response(state.chaos, vendor_label="sap_isu".upper())
        if fault is not None:
            return fault

        body_res = await parse_json_object(request)
        if body_res.is_err:
            return body_res.unwrap_err()
        body = body_res.unwrap()

        reservation = await state.idempotency.reserve(
            idempotency_key=idempotency_key, prefix=prefix
        )
        entity_header = format_odata_entity_id(odata_base_path, reservation.ack_id)
        if reservation.is_duplicate:
            return JSONResponse(
                status_code=200,
                content={"d": {id_field: reservation.ack_id, "Duplicate": True}},
                headers={"OData-EntityId": entity_header},
            )

        try:
            rec = SapEntityRecord(
                sap_entity_id=reservation.ack_id,
                entity_set=entity_set,
                idempotency_key=idempotency_key,
                method="POST",
                payload=body,
            )
            state.record_entity(f"{entity_set}:{reservation.ack_id}", rec)
            state.sap_requests_log.append(rec)
            await state.idempotency.commit(
                idempotency_key=idempotency_key,
                ack_id=reservation.ack_id,
                generation=reservation.generation,
            )
        except BaseException:
            await state.idempotency.release_on_failure(
                idempotency_key=idempotency_key,
                ack_id=reservation.ack_id,
                generation=reservation.generation,
            )
            raise

        return JSONResponse(
            status_code=201,
            content={"d": {id_field: reservation.ack_id, "Status": "CREATED"}},
            headers={"OData-EntityId": entity_header},
        )

    async def _handle_sap_patch(
        *,
        request: Request,
        entity_set: str,
        entity_key: str,
        odata_base_path: str,
        idempotency_key: str,
    ) -> Response:
        auth_err = state.oauth.check_request(request)
        if auth_err is not None:
            return auth_err
        fault = evaluate_rest_chaos_response(state.chaos, vendor_label="sap_isu".upper())
        if fault is not None:
            return fault

        key_res = decode_odata_key(entity_key)
        if key_res.is_err:
            return key_res.unwrap_err()
        clean_key = key_res.unwrap()

        body_res = await parse_json_object(request)
        if body_res.is_err:
            return body_res.unwrap_err()
        body = body_res.unwrap()

        reservation = await state.idempotency.reserve_existing_value(
            idempotency_key=idempotency_key, value=clean_key
        )
        entity_header = format_odata_entity_id(odata_base_path, reservation.ack_id)
        if reservation.is_duplicate:
            return Response(status_code=204, headers={"OData-EntityId": entity_header})

        try:
            rec = SapEntityRecord(
                sap_entity_id=clean_key,
                entity_set=entity_set,
                idempotency_key=idempotency_key,
                method="PATCH",
                payload=body,
            )
            state.record_entity(f"{entity_set}:{clean_key}", rec)
            state.sap_requests_log.append(rec)
            await state.idempotency.commit(
                idempotency_key=idempotency_key,
                ack_id=reservation.ack_id,
                generation=reservation.generation,
            )
        except BaseException:
            await state.idempotency.release_on_failure(
                idempotency_key=idempotency_key,
                ack_id=reservation.ack_id,
                generation=reservation.generation,
            )
            raise

        return Response(status_code=204, headers={"OData-EntityId": entity_header})

    @app.post("/sap/opu/odata/sap/ISU_SERVICE_ORDER_SRV/ServiceOrders")
    async def sap_create_service_order(
        request: Request,
        idempotency_key: str = Header(default="", alias=IDEMPOTENCY_KEY_HEADER),
    ) -> Response:
        return await _handle_sap_create(
            request=request,
            entity_set="ServiceOrders",
            id_field="ServiceOrderId",
            prefix="SAP-SO",
            odata_base_path="/sap/opu/odata/sap/ISU_SERVICE_ORDER_SRV/ServiceOrders",
            idempotency_key=idempotency_key,
        )

    @app.patch("/sap/opu/odata/sap/ISU_SERVICE_ORDER_SRV/ServiceOrders{entity_key:path}")
    async def sap_patch_service_order(
        entity_key: str,
        request: Request,
        idempotency_key: str = Header(default="", alias=IDEMPOTENCY_KEY_HEADER),
    ) -> Response:
        return await _handle_sap_patch(
            request=request,
            entity_set="ServiceOrders",
            entity_key=entity_key,
            odata_base_path="/sap/opu/odata/sap/ISU_SERVICE_ORDER_SRV/ServiceOrders",
            idempotency_key=idempotency_key,
        )

    @app.post("/sap/opu/odata/sap/ISU_WORK_ORDER_SRV/WorkOrders")
    async def sap_create_work_order(
        request: Request,
        idempotency_key: str = Header(default="", alias=IDEMPOTENCY_KEY_HEADER),
    ) -> Response:
        return await _handle_sap_create(
            request=request,
            entity_set="WorkOrders",
            id_field="WorkOrderId",
            prefix="SAP-WO",
            odata_base_path="/sap/opu/odata/sap/ISU_WORK_ORDER_SRV/WorkOrders",
            idempotency_key=idempotency_key,
        )

    @app.patch("/sap/opu/odata/sap/ISU_WORK_ORDER_SRV/WorkOrders{entity_key:path}")
    async def sap_patch_work_order(
        entity_key: str,
        request: Request,
        idempotency_key: str = Header(default="", alias=IDEMPOTENCY_KEY_HEADER),
    ) -> Response:
        return await _handle_sap_patch(
            request=request,
            entity_set="WorkOrders",
            entity_key=entity_key,
            odata_base_path="/sap/opu/odata/sap/ISU_WORK_ORDER_SRV/WorkOrders",
            idempotency_key=idempotency_key,
        )

    @app.post("/sap/opu/odata/sap/ISU_DEVICE_SRV/Devices")
    async def sap_create_device(
        request: Request,
        idempotency_key: str = Header(default="", alias=IDEMPOTENCY_KEY_HEADER),
    ) -> Response:
        return await _handle_sap_create(
            request=request,
            entity_set="Devices",
            id_field="DeviceId",
            prefix="SAP-DEV",
            odata_base_path="/sap/opu/odata/sap/ISU_DEVICE_SRV/Devices",
            idempotency_key=idempotency_key,
        )

    @app.patch("/sap/opu/odata/sap/ISU_DEVICE_SRV/Devices{entity_key:path}")
    async def sap_patch_device(
        entity_key: str,
        request: Request,
        idempotency_key: str = Header(default="", alias=IDEMPOTENCY_KEY_HEADER),
    ) -> Response:
        return await _handle_sap_patch(
            request=request,
            entity_set="Devices",
            entity_key=entity_key,
            odata_base_path="/sap/opu/odata/sap/ISU_DEVICE_SRV/Devices",
            idempotency_key=idempotency_key,
        )
