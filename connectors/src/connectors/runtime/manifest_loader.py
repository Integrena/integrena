"""Declarative connector manifest validation and HES/MDM registry loader (zero vertical imports)."""

from __future__ import annotations

import json
import math
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from enum import StrEnum
from pathlib import Path
from types import MappingProxyType
from typing import Protocol

import structlog

from connectors.apps.itron.entities.operations import ItronOpenWayHesConnector
from connectors.apps.itron_ee.entities.batches import ItronEeMdmEgressAdapter
from connectors.apps.landis_gyr.entities.operations import LandisGyrHesConnector
from connectors.apps.oracle_mdm.entities.batches import OracleMdmEgressAdapter
from connectors.apps.sensus.entities.operations import SensusFlexNetHesConnector
from connectors.apps.siemens.entities.operations import SiemensEnergyIpHesConnector
from connectors.apps.zonos.entities.operations import ZonosHesConnector
from connectors.runtime.outbound import (
    HesConnectorPort,
    HesConnectorRegistry,
    MdmEgressPort,
    MdmEgressRegistry,
)
from delivery_ledger import DeliveryExecutorPort
from http_client import HttpClientPort, SoapClientPort, validate_endpoint_url_format
from storage import ClaimCheckPort

logger = structlog.get_logger(__name__)


class ConnectorManifestSection(StrEnum):
    """Supported top-level sections in a declarative outbound connector manifest."""

    HES = "hes"
    MDM = "mdm"
    ERP = "erp"


_SUPPORTED_HES_URL_KEYS: Mapping[str, str] = MappingProxyType(
    {
        "landis_gyr": "base_url",
        "itron": "endpoint_url",
        "zonos": "base_url",
        "siemens": "base_url",
        "sensus": "base_url",
    }
)
_SUPPORTED_MDM_URL_KEYS: Mapping[str, str] = MappingProxyType(
    {
        "oracle_mdm": "endpoint_url",
        "itron_ee": "endpoint_url",
    }
)
_SUPPORTED_ERP_URL_KEYS: Mapping[str, str] = MappingProxyType(
    {
        "sap_isu": "base_url",
    }
)


@dataclass(frozen=True)
class LoadedConnectorManifest:
    """Validated registries, ERP base URLs, and egress rate limits from a JSON manifest."""

    hes_registry: HesConnectorRegistry
    mdm_registry: MdmEgressRegistry
    erp_endpoints: Mapping[str, str]
    egress_rate_limits: Mapping[str, float]


def _req_url(section: Mapping[str, object], key: str, *, label: str) -> str:
    val = section.get(key)
    if not isinstance(val, str) or not val.strip():
        raise ValueError(f"Connector manifest '{label}.{key}' must be a non-empty URL string.")
    return validate_endpoint_url_format(val.strip(), field_name=f"{label}.{key}")


def _parse_positive_rps(raw_rps: object, *, label: str) -> float:
    if (
        isinstance(raw_rps, bool)
        or not isinstance(raw_rps, int | float)
        or not math.isfinite(float(raw_rps))
        or float(raw_rps) <= 0.0
    ):
        raise ValueError(f"Connector manifest '{label}.max_rps' must be a finite number > 0.")
    return float(raw_rps)


def _get_manifest_section(parsed: Mapping[str, object], section_name: str) -> Mapping[str, object]:
    raw_section = parsed.get(section_name)
    if raw_section is None:
        return {}
    if not isinstance(raw_section, dict):
        raise ValueError(f"Connector manifest '{section_name}' section must be a JSON object.")
    return raw_section


def validate_connector_manifest_file(manifest_path: Path) -> dict[str, object]:
    """Validate declarative connector manifest JSON structure, supported systems, and URLs."""
    parsed: object = json.loads(manifest_path.read_text(encoding="utf-8"))
    if not isinstance(parsed, dict):
        raise ValueError("Connector manifest root must be a JSON object.")

    for section_name, expected_keys, label in (
        (ConnectorManifestSection.HES.value, _SUPPORTED_HES_URL_KEYS, "HES vendor"),
        (ConnectorManifestSection.MDM.value, _SUPPORTED_MDM_URL_KEYS, "MDM system"),
        (ConnectorManifestSection.ERP.value, _SUPPORTED_ERP_URL_KEYS, "ERP system"),
    ):
        section = _get_manifest_section(parsed, section_name)
        seen_keys: set[str] = set()
        for raw_key, raw_cfg in section.items():
            if not isinstance(raw_cfg, dict):
                raise ValueError(
                    f"Connector manifest '{section_name}.{raw_key}' must be a JSON object."
                )
            norm = str(raw_key).strip().lower()
            if norm in seen_keys:
                raise ValueError(
                    f"Duplicate {label} '{norm}' in connector manifest '{section_name}' section."
                )
            seen_keys.add(norm)
            url_key = expected_keys.get(norm)
            if url_key is None:
                raise ValueError(f"Unsupported {label} '{norm}' in connector manifest.")
            _req_url(raw_cfg, url_key, label=f"{section_name}.{norm}")
            raw_rps = raw_cfg.get("max_rps")
            if raw_rps is not None:
                _parse_positive_rps(raw_rps, label=f"{section_name}.{norm}")

    return {str(k): v for k, v in parsed.items()}


def extract_egress_rate_limits(parsed_manifest: Mapping[str, object]) -> dict[str, float]:
    """Extract validated per-slug egress RPS ceilings from a parsed connector manifest."""
    rate_limits: dict[str, float] = {}
    for section in ConnectorManifestSection:
        section_map = _get_manifest_section(parsed_manifest, section.value)
        for raw_slug, raw_cfg in section_map.items():
            if isinstance(raw_cfg, dict) and raw_cfg.get("max_rps") is not None:
                norm = str(raw_slug).strip().lower()
                rate_limits[norm] = _parse_positive_rps(
                    raw_cfg["max_rps"], label=f"{section.value}.{norm}"
                )
    return rate_limits


_HesFactory = Callable[
    [Mapping[str, object], str, HttpClientPort, SoapClientPort, DeliveryExecutorPort],
    HesConnectorPort,
]

_HES_CONNECTOR_FACTORIES: Mapping[str, _HesFactory] = MappingProxyType(
    {
        "landis_gyr": lambda cfg, v, http, _soap, deliv: LandisGyrHesConnector(
            base_url=_req_url(cfg, "base_url", label=f"hes.{v}"),
            http_client=http,
            delivery_executor=deliv,
        ),
        "itron": lambda cfg, v, _http, soap, deliv: ItronOpenWayHesConnector(
            endpoint_url=_req_url(cfg, "endpoint_url", label=f"hes.{v}"),
            soap_client=soap,
            delivery_executor=deliv,
        ),
        "zonos": lambda cfg, v, http, _soap, deliv: ZonosHesConnector(
            base_url=_req_url(cfg, "base_url", label=f"hes.{v}"),
            http_client=http,
            delivery_executor=deliv,
        ),
        "siemens": lambda cfg, v, http, _soap, deliv: SiemensEnergyIpHesConnector(
            base_url=_req_url(cfg, "base_url", label=f"hes.{v}"),
            http_client=http,
            delivery_executor=deliv,
        ),
        "sensus": lambda cfg, v, http, _soap, deliv: SensusFlexNetHesConnector(
            base_url=_req_url(cfg, "base_url", label=f"hes.{v}"),
            http_client=http,
            delivery_executor=deliv,
        ),
    }
)

_MdmFactory = Callable[
    [
        Mapping[str, object],
        str,
        HttpClientPort,
        SoapClientPort,
        ClaimCheckPort,
        DeliveryExecutorPort,
    ],
    MdmEgressPort,
]

_MDM_EGRESS_FACTORIES: Mapping[str, _MdmFactory] = MappingProxyType(
    {
        "oracle_mdm": lambda cfg, s, http, _soap, cc, deliv: OracleMdmEgressAdapter(
            endpoint_url=_req_url(cfg, "endpoint_url", label=f"mdm.{s}"),
            http_client=http,
            claim_check_router=cc,
            delivery_executor=deliv,
        ),
        "itron_ee": lambda cfg, s, _http, soap, cc, deliv: ItronEeMdmEgressAdapter(
            endpoint_url=_req_url(cfg, "endpoint_url", label=f"mdm.{s}"),
            soap_client=soap,
            claim_check_router=cc,
            delivery_executor=deliv,
        ),
    }
)


def load_connector_manifest(
    manifest_path: Path,
    *,
    http_client: HttpClientPort,
    soap_client: SoapClientPort,
    claim_check_router: ClaimCheckPort,
    delivery_executor: DeliveryExecutorPort,
    parsed_manifest: Mapping[str, object] | None = None,
) -> LoadedConnectorManifest:
    """Build HES/MDM connector registries, ERP URLs, and egress rate limits from JSON."""
    parsed = (
        dict(parsed_manifest)
        if parsed_manifest is not None
        else validate_connector_manifest_file(manifest_path)
    )
    hes_connectors: list[HesConnectorPort] = []
    for vendor_key, raw_cfg in _get_manifest_section(
        parsed, ConnectorManifestSection.HES.value
    ).items():
        if not isinstance(raw_cfg, dict):
            continue
        v = str(vendor_key).strip().lower()
        factory = _HES_CONNECTOR_FACTORIES.get(v)
        if factory is not None:
            hes_connectors.append(factory(raw_cfg, v, http_client, soap_client, delivery_executor))

    mdm_adapters: list[MdmEgressPort] = []
    for system_key, raw_cfg in _get_manifest_section(
        parsed, ConnectorManifestSection.MDM.value
    ).items():
        if not isinstance(raw_cfg, dict):
            continue
        s = str(system_key).strip().lower()
        mdm_factory = _MDM_EGRESS_FACTORIES.get(s)
        if mdm_factory is not None:
            mdm_adapters.append(
                mdm_factory(
                    raw_cfg, s, http_client, soap_client, claim_check_router, delivery_executor
                )
            )

    erp_endpoints: dict[str, str] = {}
    for erp_key, raw_cfg in _get_manifest_section(
        parsed, ConnectorManifestSection.ERP.value
    ).items():
        if not isinstance(raw_cfg, dict):
            continue
        e = str(erp_key).strip().lower()
        url_key = _SUPPORTED_ERP_URL_KEYS.get(e)
        if url_key is not None:
            erp_endpoints[e] = _req_url(raw_cfg, url_key, label=f"erp.{e}")

    rate_limits = extract_egress_rate_limits(parsed)
    logger.info(
        "connector_manifest_loaded",
        hes_count=len(hes_connectors),
        mdm_count=len(mdm_adapters),
        erp_count=len(erp_endpoints),
    )
    return LoadedConnectorManifest(
        hes_registry=HesConnectorRegistry(hes_connectors),
        mdm_registry=MdmEgressRegistry(mdm_adapters),
        erp_endpoints=MappingProxyType(erp_endpoints),
        egress_rate_limits=MappingProxyType(rate_limits),
    )


def load_optional_connector_manifest(
    manifest_path: Path | None,
    *,
    http_client: HttpClientPort,
    soap_client: SoapClientPort,
    claim_check_router: ClaimCheckPort,
    delivery_executor: DeliveryExecutorPort,
) -> LoadedConnectorManifest:
    """Hydrate connector registries from manifest_path, or return empty registries when None."""
    if manifest_path is None:
        return LoadedConnectorManifest(
            hes_registry=HesConnectorRegistry(),
            mdm_registry=MdmEgressRegistry(),
            erp_endpoints=MappingProxyType({}),
            egress_rate_limits=MappingProxyType({}),
        )
    return load_connector_manifest(
        manifest_path,
        http_client=http_client,
        soap_client=soap_client,
        claim_check_router=claim_check_router,
        delivery_executor=delivery_executor,
    )


class _HasConnectorsManifestPath(Protocol):
    @property
    def connectors_manifest_path(self) -> Path | None: ...


def validate_connector_manifest_from_settings(
    settings: _HasConnectorsManifestPath,
    environ: Mapping[str, str] | None = None,
) -> None:
    """Startup validator checking INTEGRENA_CONNECTORS_MANIFEST_PATH when configured."""
    manifest_path: Path | None
    if environ is not None:
        raw = environ.get("INTEGRENA_CONNECTORS_MANIFEST_PATH", "").strip()
        manifest_path = Path(raw) if raw else None
    else:
        manifest_path = settings.connectors_manifest_path
    if manifest_path is not None:
        validate_connector_manifest_file(manifest_path)


__all__ = [
    "ConnectorManifestSection",
    "LoadedConnectorManifest",
    "extract_egress_rate_limits",
    "load_connector_manifest",
    "load_optional_connector_manifest",
    "validate_connector_manifest_file",
    "validate_connector_manifest_from_settings",
]
