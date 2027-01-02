"""State models and OData key codecs for the SAP IS-U CIS/ERP simulator."""

from __future__ import annotations

import re
import threading
from collections import OrderedDict
from dataclasses import dataclass, field
from datetime import datetime
from urllib.parse import quote, unquote

from fastapi.responses import JSONResponse

from gridtwin.chaos import ChaosEngine
from gridtwin.systems.common.discovery_routes import BoundedRingBuffer, OAuthTokenState
from gridtwin.systems.common.http_parsing import IdempotencyTracker
from seedwork import JsonDict, Result

_ODATA_KEY_RE = re.compile(r"\A\('((?:[^']|'')+)'\)\Z")
_CONTROL_CHAR_RE = re.compile(r"[\x00-\x1f\x7f]")
CIS_ENTITIES: tuple[str, ...] = ("Consumers", "Premises", "ServicePoints", "ServiceOrders")
ORDER_TYPES: tuple[str, ...] = ("REMOTE_CONNECT", "REMOTE_DISCONNECT", "METER_SWAP")
DEFAULT_MAX_SAP_ENTITIES = 20_000


@dataclass(frozen=True)
class SapEntityRecord:
    """Recorded SAP IS-U OData entity created or patched."""

    sap_entity_id: str
    entity_set: str
    idempotency_key: str
    method: str
    payload: JsonDict


@dataclass(frozen=True)
class CisBillingStatusOverride:
    """Configurable live CIS billing-status flags for an account number."""

    account_number: str
    is_paid_in_full: bool = False
    is_life_support: bool = False
    is_critical_infrastructure: bool = False
    has_active_dispute_or_payment_plan: bool = False


@dataclass(frozen=True)
class CisBillingStatusRequestRecord:
    """Recorded live billing-status lookup received by the SAP IS-U simulator."""

    account_numbers: tuple[str, ...]
    correlation_id: str
    requested_at_utc: datetime


@dataclass
class SapIsuSimulatorState:
    """Inspectable per-instance state for SAP IS-U CIS/ERP simulator with bounded O(1) memory."""

    chaos: ChaosEngine = field(default_factory=ChaosEngine)
    idempotency: IdempotencyTracker = field(default_factory=IdempotencyTracker)
    oauth: OAuthTokenState = field(default_factory=OAuthTokenState)
    sap_entities: OrderedDict[str, SapEntityRecord] = field(default_factory=OrderedDict)
    sap_requests_log: BoundedRingBuffer[SapEntityRecord] = field(default_factory=BoundedRingBuffer)
    billing_overrides: OrderedDict[str, CisBillingStatusOverride] = field(
        default_factory=OrderedDict
    )
    billing_status_requests: BoundedRingBuffer[CisBillingStatusRequestRecord] = field(
        default_factory=BoundedRingBuffer
    )
    max_sap_entities: int = DEFAULT_MAX_SAP_ENTITIES
    _entities_lock: threading.Lock = field(default_factory=threading.Lock, init=False, repr=False)

    def record_entity(self, key: str, rec: SapEntityRecord) -> None:
        with self._entities_lock:
            self.sap_entities[key] = rec
            self.sap_entities.move_to_end(key)
            while len(self.sap_entities) > self.max_sap_entities:
                self.sap_entities.popitem(last=False)

    def clear_entities(self) -> None:
        with self._entities_lock:
            self.sap_entities.clear()

    def set_billing_override(self, override: CisBillingStatusOverride) -> None:
        acct = override.account_number.strip()
        if acct:
            with self._entities_lock:
                self.billing_overrides[acct] = override
                self.billing_overrides.move_to_end(acct)
                while len(self.billing_overrides) > self.max_sap_entities:
                    self.billing_overrides.popitem(last=False)

    def get_billing_override(self, account_number: str) -> CisBillingStatusOverride | None:
        with self._entities_lock:
            return self.billing_overrides.get(account_number.strip())

    def clear_billing_overrides(self) -> None:
        with self._entities_lock:
            self.billing_overrides.clear()

    @property
    def duplicate_delivery_attempts(self) -> int:
        return self.idempotency.duplicate_attempts


def decode_odata_key(raw_entity_key: str) -> Result[str, JSONResponse]:
    decoded_segment = unquote(raw_entity_key)
    if _CONTROL_CHAR_RE.search(decoded_segment):
        return Result.fail(
            JSONResponse(
                status_code=400,
                content={
                    "error": "INVALID_ODATA_KEY",
                    "message": "OData entity key contains forbidden control characters.",
                },
            )
        )
    match = _ODATA_KEY_RE.fullmatch(decoded_segment)
    if match is None:
        return Result.fail(
            JSONResponse(
                status_code=400,
                content={
                    "error": "INVALID_ODATA_KEY",
                    "message": f"Malformed OData entity key segment: '{raw_entity_key}'",
                },
            )
        )
    return Result.ok(match.group(1).replace("''", "'"))


def format_odata_entity_id(odata_base_path: str, entity_id: str) -> str:
    escaped = quote(entity_id.replace("'", "''"), safe="")
    return f"{odata_base_path}('{escaped}')"
