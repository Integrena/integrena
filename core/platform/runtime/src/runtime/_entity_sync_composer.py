"""Transport-free composer building one immutable SyncableEntityRegistry from enabled manifests."""

from __future__ import annotations

from collections.abc import Sequence

from database import SessionProviderPort
from entity_sync import (
    SyncableEntityAdapterPort,
    SyncableEntityRegistry,
    build_syncable_entity_registry,
)
from runtime.loader import resolve_callable_ref
from runtime.manifest import ModuleManifest


def compose_syncable_entities(
    manifests: Sequence[ModuleManifest],
    db_provider: SessionProviderPort,
) -> SyncableEntityRegistry:
    """Resolve all declarative ``syncable_entity_factories`` into one immutable registry."""
    adapters: list[SyncableEntityAdapterPort] = []
    for manifest in manifests:
        for factory_ref in manifest.syncable_entity_factories:
            res = resolve_callable_ref(factory_ref)
            if res.is_err:
                raise RuntimeError(
                    f"Failed to load syncable_entity_factory '{factory_ref}' for "
                    f"'{manifest.name}': {res.unwrap_err().message}"
                )
            factory = res.unwrap()
            if not callable(factory):
                raise TypeError(
                    f"syncable_entity_factory '{factory_ref}' for '{manifest.name}' "
                    f"is not callable (got {type(factory).__name__})."
                )
            built = factory(db_provider)
            if isinstance(built, (tuple, list)):
                adapters.extend(built)
            else:
                adapters.append(built)
    return build_syncable_entity_registry(adapters)


__all__ = ["compose_syncable_entities"]
