"""Industry-agnostic REST entity discovery & batch extraction subpackage."""

from connections.discovery.connector import GenericRestDiscoveryConnector
from connections.discovery.ports import EntityBatchPage, EntityDiscoveryPort
from connections.manifests import (
    DiscoveredEntityField,
    DiscoveredEntitySchema,
    EmptyDiscoveryCatalog,
    EntityDiscoveryCatalogPort,
    ManifestDiscoveryCatalog,
)

__all__ = [
    "DiscoveredEntityField",
    "DiscoveredEntitySchema",
    "EmptyDiscoveryCatalog",
    "EntityBatchPage",
    "EntityDiscoveryCatalogPort",
    "EntityDiscoveryPort",
    "GenericRestDiscoveryConnector",
    "ManifestDiscoveryCatalog",
]
