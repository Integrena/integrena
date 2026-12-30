"""Industry-agnostic entity discovery, topic inspection, and path inspection subpackage."""

from connections.discovery.connector import GenericRestDiscoveryConnector
from connections.discovery.path_validation import (
    filter_keys_by_glob,
    matches_filename_glob,
    validate_filename_glob,
    validate_inspection_directory,
)
from connections.discovery.ports import (
    DiscoveredEntitiesResult,
    EntityBatchPage,
    EntityDiscoveryPort,
    InspectedMessageSampleDto,
    InspectedPathEntryDto,
    InspectedTopicDto,
    PathInspectionPort,
    PathInspectionResult,
    TopicInspectionPort,
    TopicInspectionResult,
)
from connections.discovery.strategies import (
    CuratedCatalogMetadataStrategy,
    EntityMetadataStrategyPort,
    EntityMetadataStrategyRegistry,
    LiveHttpMetadataStrategy,
    UnsupportedDiscoveryStrategy,
)
from connections.manifests import (
    DiscoveredEntityField,
    DiscoveredEntitySchema,
    EmptyDiscoveryCatalog,
    EntityDiscoveryCatalogPort,
    ManifestDiscoveryCatalog,
)

__all__ = [
    "CuratedCatalogMetadataStrategy",
    "DiscoveredEntitiesResult",
    "DiscoveredEntityField",
    "DiscoveredEntitySchema",
    "EmptyDiscoveryCatalog",
    "EntityBatchPage",
    "EntityDiscoveryCatalogPort",
    "EntityDiscoveryPort",
    "EntityMetadataStrategyPort",
    "EntityMetadataStrategyRegistry",
    "GenericRestDiscoveryConnector",
    "InspectedMessageSampleDto",
    "InspectedPathEntryDto",
    "InspectedTopicDto",
    "LiveHttpMetadataStrategy",
    "ManifestDiscoveryCatalog",
    "PathInspectionPort",
    "PathInspectionResult",
    "TopicInspectionPort",
    "TopicInspectionResult",
    "UnsupportedDiscoveryStrategy",
    "filter_keys_by_glob",
    "matches_filename_glob",
    "validate_filename_glob",
    "validate_inspection_directory",
]
