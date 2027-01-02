"""Ref-counted, SSRF-enforced pool caching outbound broker publishers by connection_id."""

from __future__ import annotations

import asyncio
import weakref
from collections import OrderedDict
from collections.abc import AsyncIterator, Sequence
from contextlib import asynccontextmanager

from pubsub.connection_factory._builders import (
    BrokerConnectionBuilderPort,
    BrokerConnectionProfile,
)
from pubsub.connection_factory._pool_lifecycle import (
    PooledPublisherEntry,
    safe_close_all_entries,
    safe_close_publisher,
    start_publisher_safely,
)
from pubsub.connection_factory._registry import BrokerConnectionBuilderRegistry
from pubsub.connection_factory._ssrf import validate_broker_endpoints_ssrf
from pubsub.ports import (
    BatchConsumerPort,
    BatchMessageHandler,
    MessagePublisherPort,
    OAuthTokenProviderPort,
    SchemaValidatorPort,
)
from security import AsyncHostResolverPort, HostResolverPort, SsrfPolicy
from seedwork import DomainError, Result, TransientError


class ConnectionBrokerPool:
    """Ref-counted, SSRF-enforced pool caching outbound broker publishers by connection_id.

    Security Boundary Note (L3/L4 Defense-in-Depth):
    ``validate_broker_endpoints_ssrf`` enforces L7 bootstrap-broker SSRF checks prior to
    creating a client. Because native broker clients (e.g. ``librdkafka``) resolve DNS
    independently and follow broker ``MetadataResponse.advertised.listeners``, production
    Utility Cells MUST pair this pool with TLS hostname verification (``check_hostname=True``,
    hardcoded in ``KafkaConnectionBuilder``) AND Kubernetes egress ``NetworkPolicy`` rules
    blocking cloud IMDS (``169.254.169.254/32``, ``fd00:ec2::254/128``) and cell-internal
    control-plane services (PostgreSQL, Temporal, RustFS).
    """

    def __init__(
        self,
        *,
        builders: Sequence[BrokerConnectionBuilderPort] | None = None,
        builder_registry: BrokerConnectionBuilderRegistry | None = None,
        ssrf_policy: SsrfPolicy | None = None,
        host_resolver: AsyncHostResolverPort | HostResolverPort | None = None,
        max_cached_connections: int = 64,
    ) -> None:
        if isinstance(max_cached_connections, bool) or max_cached_connections <= 0:
            raise ValueError("max_cached_connections must be a positive integer")
        if builders is not None and builder_registry is not None:
            raise ValueError("Specify either builders or builder_registry, not both")
        if builder_registry is not None:
            self._registry = builder_registry
        elif builders is not None:
            self._registry = BrokerConnectionBuilderRegistry(builders)
        else:
            self._registry = BrokerConnectionBuilderRegistry.with_defaults()
        self._ssrf_policy = ssrf_policy or SsrfPolicy()
        self._host_resolver = host_resolver
        self._max_cached = max_cached_connections
        self._publishers: OrderedDict[str, PooledPublisherEntry] = OrderedDict()
        self._pool_lock = asyncio.Lock()
        self._conn_locks: weakref.WeakValueDictionary[str, asyncio.Lock] = (
            weakref.WeakValueDictionary()
        )
        self._closed = False

    def _get_conn_lock(self, connection_id: str) -> asyncio.Lock:
        lock = self._conn_locks.get(connection_id)
        if lock is None:
            lock = asyncio.Lock()
            self._conn_locks[connection_id] = lock
        return lock

    @property
    def supported_schemes(self) -> tuple[str, ...]:
        return self._registry.supported_schemes

    @property
    def cached_connection_ids(self) -> tuple[str, ...]:
        return tuple(self._publishers.keys())

    @asynccontextmanager
    async def acquire_publisher(
        self,
        profile: BrokerConnectionProfile,
        *,
        schema_validator: SchemaValidatorPort | None = None,
        oauth_token_provider: OAuthTokenProviderPort | None = None,
    ) -> AsyncIterator[Result[MessagePublisherPort, DomainError]]:
        """Lease a started publisher safely; retires rotated/evicted handles outside pool lock."""
        builder_res = self._registry.resolve(profile.scheme)
        if builder_res.is_err:
            yield Result.fail(builder_res.unwrap_err())
            return
        builder = builder_res.unwrap()

        fingerprint = profile.config_fingerprint
        leased_entry: PooledPublisherEntry | None = None
        failure: DomainError | None = None
        to_close_now: list[PooledPublisherEntry] = []
        conn_lock: asyncio.Lock | None = None

        async with self._pool_lock:
            if self._closed:
                failure = TransientError(
                    code="BROKER_POOL_CLOSED",
                    message="ConnectionBrokerPool is closing or closed.",
                    remediation_hint="Retry publication on an active worker instance.",
                )
            else:
                existing = self._publishers.get(profile.connection_id)
                if (
                    existing is not None
                    and not existing.retired
                    and existing.config_fingerprint == fingerprint
                ):
                    self._publishers.move_to_end(profile.connection_id)
                    existing.in_flight += 1
                    leased_entry = existing
                else:
                    conn_lock = self._get_conn_lock(profile.connection_id)

        if failure is not None:
            yield Result.fail(failure)
            return

        if leased_entry is None and conn_lock is not None:
            async with conn_lock:
                async with self._pool_lock:
                    if self._closed:
                        failure = TransientError(
                            code="BROKER_POOL_CLOSED",
                            message="ConnectionBrokerPool is closing or closed.",
                            remediation_hint="Retry publication on an active worker instance.",
                        )
                    else:
                        rechecked = self._publishers.get(profile.connection_id)
                        if (
                            rechecked is not None
                            and not rechecked.retired
                            and rechecked.config_fingerprint == fingerprint
                        ):
                            self._publishers.move_to_end(profile.connection_id)
                            rechecked.in_flight += 1
                            leased_entry = rechecked

                if failure is None and leased_entry is None:
                    ssrf_res = await validate_broker_endpoints_ssrf(
                        profile.endpoints,
                        policy=self._ssrf_policy,
                        resolver=self._host_resolver,
                    )
                    if ssrf_res.is_err:
                        failure = ssrf_res.unwrap_err()
                    else:
                        built_res = builder.build_publisher(
                            profile,
                            schema_validator=schema_validator,
                            oauth_token_provider=oauth_token_provider,
                        )
                        if built_res.is_err:
                            failure = built_res.unwrap_err()
                        else:
                            start_res = await start_publisher_safely(
                                built_res.unwrap(), profile=profile
                            )
                            if start_res.is_err:
                                failure = start_res.unwrap_err()
                            else:
                                new_publisher = start_res.unwrap()
                                new_entry = PooledPublisherEntry(
                                    connection_id=profile.connection_id,
                                    config_fingerprint=fingerprint,
                                    publisher=new_publisher,
                                    in_flight=1,
                                )
                                close_uninstalled = False
                                async with self._pool_lock:
                                    if self._closed:
                                        close_uninstalled = True
                                    else:
                                        replaced = self._publishers.pop(profile.connection_id, None)
                                        if replaced is not None:
                                            replaced.retired = True
                                            if replaced.in_flight == 0 and not replaced.closed:
                                                replaced.closed = True
                                                to_close_now.append(replaced)

                                        while len(self._publishers) >= self._max_cached:
                                            evict_key = self._select_eviction_key()
                                            evicted = self._publishers.pop(evict_key)
                                            evicted.retired = True
                                            if evicted.in_flight == 0 and not evicted.closed:
                                                evicted.closed = True
                                                to_close_now.append(evicted)

                                        self._publishers[profile.connection_id] = new_entry
                                        leased_entry = new_entry

                                if close_uninstalled:
                                    await asyncio.shield(
                                        safe_close_publisher(
                                            new_publisher, connection_id=profile.connection_id
                                        )
                                    )
                                    failure = TransientError(
                                        code="BROKER_POOL_CLOSED",
                                        message="ConnectionBrokerPool is closing or closed.",
                                        remediation_hint="Retry publication on an active worker instance.",
                                    )

        if failure is not None:
            yield Result.fail(failure)
            return

        if leased_entry is None:
            yield Result.fail(
                TransientError(
                    code="BROKER_POOL_LEASE_UNAVAILABLE",
                    message=f"Unable to acquire broker publisher lease for '{profile.connection_id}'.",
                    remediation_hint="Retry acquiring the broker publisher.",
                )
            )
            return

        try:
            if to_close_now:
                await safe_close_all_entries(to_close_now)
            yield Result.ok(leased_entry.publisher)
        finally:
            leased_entry.in_flight = max(0, leased_entry.in_flight - 1)
            should_close = (
                leased_entry.retired and leased_entry.in_flight == 0 and not leased_entry.closed
            )
            if should_close:
                leased_entry.closed = True
                await asyncio.shield(
                    safe_close_publisher(
                        leased_entry.publisher, connection_id=leased_entry.connection_id
                    )
                )

    def _select_eviction_key(self) -> str:
        for conn_id, entry in self._publishers.items():
            if entry.in_flight == 0:
                return conn_id
        return next(iter(self._publishers.keys()))

    async def invalidate(
        self,
        connection_id: str,
        *,
        expected_publisher: MessagePublisherPort | None = None,
    ) -> None:
        """Detach and retire a cached publisher (CAS-guarded when expected_publisher is supplied)."""
        to_close: PooledPublisherEntry | None = None
        async with self._pool_lock:
            entry = self._publishers.get(connection_id)
            if entry is not None and (
                expected_publisher is None or entry.publisher is expected_publisher
            ):
                self._publishers.pop(connection_id, None)
                entry.retired = True
                if entry.in_flight == 0 and not entry.closed:
                    entry.closed = True
                    to_close = entry
        if to_close is not None:
            await asyncio.shield(
                safe_close_publisher(to_close.publisher, connection_id=to_close.connection_id)
            )

    async def build_consumer(
        self,
        profile: BrokerConnectionProfile,
        *,
        source_uri: str,
        group_id: str,
        handler: BatchMessageHandler,
        dlq_publisher: MessagePublisherPort | None = None,
        dlq_destination_uri: str | None = None,
        max_batch_size: int = 1000,
        max_batch_wait_ms: int = 200,
        max_batch_bytes: int | None = None,
        oauth_token_provider: OAuthTokenProviderPort | None = None,
    ) -> Result[BatchConsumerPort, DomainError]:
        """Build a dedicated non-pooled consumer after SSRF/DNS endpoint validation."""
        if self._closed:
            return Result.fail(
                TransientError(
                    code="BROKER_POOL_CLOSED",
                    message="ConnectionBrokerPool is closing or closed.",
                    remediation_hint="Retry building the consumer on an active worker instance.",
                )
            )
        builder_res = self._registry.resolve(profile.scheme)
        if builder_res.is_err:
            return Result.fail(builder_res.unwrap_err())
        builder = builder_res.unwrap()
        ssrf_res = await validate_broker_endpoints_ssrf(
            profile.endpoints,
            policy=self._ssrf_policy,
            resolver=self._host_resolver,
        )
        if ssrf_res.is_err:
            return Result.fail(ssrf_res.unwrap_err())
        if self._closed:
            return Result.fail(
                TransientError(
                    code="BROKER_POOL_CLOSED",
                    message="ConnectionBrokerPool is closing or closed.",
                    remediation_hint="Retry building the consumer on an active worker instance.",
                )
            )
        return builder.build_consumer(
            profile,
            source_uri=source_uri,
            group_id=group_id,
            handler=handler,
            dlq_publisher=dlq_publisher,
            dlq_destination_uri=dlq_destination_uri,
            max_batch_size=max_batch_size,
            max_batch_wait_ms=max_batch_wait_ms,
            max_batch_bytes=max_batch_bytes,
            oauth_token_provider=oauth_token_provider,
        )

    async def aclose(self) -> None:
        """Retire all cached publishers and flush/close idle handles cleanly outside the lock."""
        to_close: list[PooledPublisherEntry] = []
        async with self._pool_lock:
            self._closed = True
            entries = list(self._publishers.values())
            self._publishers.clear()
            for entry in entries:
                entry.retired = True
                if entry.in_flight == 0 and not entry.closed:
                    entry.closed = True
                    to_close.append(entry)
        if to_close:
            await safe_close_all_entries(to_close)
