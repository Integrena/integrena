"""Energy-specific operator audit action identifiers recorded in platform audit_log."""

from __future__ import annotations

from enum import StrEnum


class EnergyAuditAction(StrEnum):
    """Energy-specific operator mutation actions recorded in platform audit_log."""

    QUARANTINE_REPROCESS = "QUARANTINE_REPROCESS"
    EXTRACTION_SLICE_REPLAY = "EXTRACTION_SLICE_REPLAY"
    DISCONNECT_BATCH_CANCEL = "DISCONNECT_BATCH_CANCEL"
    OBIS_CODE_CREATE = "OBIS_CODE_CREATE"
    OBIS_CODE_UPDATE = "OBIS_CODE_UPDATE"
    OBIS_CODE_DELETE = "OBIS_CODE_DELETE"
    OBIS_CODE_IMPORT = "OBIS_CODE_IMPORT"
