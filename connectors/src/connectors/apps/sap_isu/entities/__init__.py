"""SAP IS-U OData entity upsert operations."""

from __future__ import annotations

from connectors.apps.sap_isu.entities.operations import (
    SAP_DEVICES_PATH,
    SAP_ISU_SYSTEM_KEY,
    SAP_SERVICE_ORDERS_PATH,
    SAP_WORK_ORDERS_PATH,
    SapIsuODataEntityClient,
)

__all__ = [
    "SAP_DEVICES_PATH",
    "SAP_ISU_SYSTEM_KEY",
    "SAP_SERVICE_ORDERS_PATH",
    "SAP_WORK_ORDERS_PATH",
    "SapIsuODataEntityClient",
]
