"""Declarative composers building immutable InboundHandler and CorrelationExpiry registries."""

from __future__ import annotations

from collections.abc import Sequence
from types import MappingProxyType

from correlation import ExpiredCorrelationHandlerFn, ExpiredCorrelationHandlerRegistry
from ingress import InboundBindingConfig, InboundHandlerRegistry
from runtime._worker_context import RuntimeContext
from runtime.loader import resolve_callable_ref
from runtime.manifest import ModuleManifest


def compose_inbound_handlers(
    manifests: Sequence[ModuleManifest],
    ctx: RuntimeContext,
) -> InboundHandlerRegistry:
    """Resolve all declarative ``inbound_handlers`` specs into one immutable registry."""
    merged: dict[str, InboundBindingConfig] = {}
    for manifest in manifests:
        for spec in manifest.inbound_handlers:
            res = resolve_callable_ref(spec.factory)
            if res.is_err:
                raise RuntimeError(
                    f"Failed to load inbound handler factory '{spec.factory}' for "
                    f"'{manifest.name}': {res.unwrap_err().message}"
                )
            factory = res.unwrap()
            if not callable(factory):
                raise TypeError(
                    f"Inbound handler factory '{spec.factory}' for '{manifest.name}' is not callable."
                )
            binding = factory(ctx)
            if not isinstance(binding, InboundBindingConfig):
                raise TypeError(
                    f"Inbound handler factory '{spec.factory}' must return InboundBindingConfig, "
                    f"got {type(binding).__name__}."
                )
            if binding.handler_key != spec.handler_key:
                raise ValueError(
                    f"Inbound handler key mismatch: spec declared '{spec.handler_key}', "
                    f"factory returned '{binding.handler_key}'."
                )
            if binding.handler_key in merged:
                raise ValueError(f"Duplicate inbound handler_key '{binding.handler_key}'.")
            merged[binding.handler_key] = binding
    return MappingProxyType(merged)


def compose_correlation_expiry_handlers(
    manifests: Sequence[ModuleManifest],
    ctx: RuntimeContext,
) -> ExpiredCorrelationHandlerRegistry:
    """Resolve all declarative ``correlation_expiry_handlers`` specs into one immutable registry."""
    merged: dict[str, ExpiredCorrelationHandlerFn] = {}
    for manifest in manifests:
        for spec in manifest.correlation_expiry_handlers:
            res = resolve_callable_ref(spec.factory)
            if res.is_err:
                raise RuntimeError(
                    f"Failed to load correlation expiry factory '{spec.factory}' for "
                    f"'{manifest.name}': {res.unwrap_err().message}"
                )
            factory = res.unwrap()
            if not callable(factory):
                raise TypeError(
                    f"Correlation expiry factory '{spec.factory}' for '{manifest.name}' is not callable."
                )
            handler = factory(ctx)
            if not callable(handler):
                raise TypeError(
                    f"Correlation expiry factory '{spec.factory}' must return an async callable."
                )
            if spec.module_name in merged:
                raise ValueError(
                    f"Duplicate correlation_expiry_handler for module '{spec.module_name}'."
                )
            merged[spec.module_name] = handler
    return MappingProxyType(merged)


__all__ = ["compose_correlation_expiry_handlers", "compose_inbound_handlers"]
