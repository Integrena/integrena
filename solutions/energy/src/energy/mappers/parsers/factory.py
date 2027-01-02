"""Factory assembling built-in HES vendor parsers into an Open-Closed VendorParserRegistry."""

from __future__ import annotations

from energy.domain.vee.registry import VendorParserRegistry
from energy.mappers.parsers.canonical_generic import CanonicalGenericParser
from energy.mappers.parsers.itron import ItronOpenWayParser
from energy.mappers.parsers.landis_gyr import LandisGyrParser
from energy.mappers.parsers.siemens import SiemensEnergyIpParser
from energy.mappers.parsers.zonos import ZonosProfileParser


def default_vendor_parser_registry() -> VendorParserRegistry:
    """Create a VendorParserRegistry populated with all built-in HES vendor parser connectors."""
    return VendorParserRegistry(
        (
            ZonosProfileParser(),
            LandisGyrParser(),
            ItronOpenWayParser(),
            SiemensEnergyIpParser(),
            CanonicalGenericParser(),
        )
    )
