"""Swappable cloud-agnostic Silver dataset sinks."""

from energy.domain.vee.sinks.clickhouse_sink import ClickHouseSilverSink
from energy.domain.vee.sinks.composite_sink import CompositeSilverSink
from energy.domain.vee.sinks.iceberg_sink import (
    IcebergCatalogFactoryPort,
    IcebergRestConfig,
    IcebergRestSilverSink,
)
from energy.domain.vee.sinks.parquet_sink import ParquetSilverSink

__all__ = [
    "ClickHouseSilverSink",
    "CompositeSilverSink",
    "IcebergCatalogFactoryPort",
    "IcebergRestConfig",
    "IcebergRestSilverSink",
    "ParquetSilverSink",
]
