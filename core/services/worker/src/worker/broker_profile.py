"""Shared ConnectionSpec -> BrokerConnectionProfile resolver and external stream consumer factory."""

from __future__ import annotations

from collections.abc import Mapping
from pathlib import Path
from types import MappingProxyType
from typing import Protocol

from connections import (
    ConnectionAuthType,
    ConnectionProtocol,
    ConnectionSecretLookupPort,
    ConnectionSpec,
    ConnectionStatus,
    resolve_broker_connection_auth,
)
from http_client import OAuth2TokenManagerPort
from pubsub import (
    BatchConsumerPort,
    BatchMessageHandler,
    BrokerAuthMode,
    BrokerConnectionProfile,
    BrokerScheme,
    BrokerTransportRegistry,
    ConnectionBrokerPool,
    KafkaBrokerPlugin,
    KafkaSaslMechanism,
    KafkaSecurityConfig,
    MessagePublisherPort,
    OAuthTokenProviderPort,
)
from seedwork import DomainError, NotFoundError, Result, TransientError, ValidationError
from worker.pubsub_auth import _DistributedOAuth2KafkaTokenProvider

BROKER_AUTH_MODE_MAP: Mapping[ConnectionAuthType, BrokerAuthMode] = MappingProxyType(
    {
        ConnectionAuthType.NONE: BrokerAuthMode.NONE,
        ConnectionAuthType.MTLS: BrokerAuthMode.MTLS,
        ConnectionAuthType.SASL_PLAINTEXT: BrokerAuthMode.SASL_PLAINTEXT,
        ConnectionAuthType.SASL_SSL: BrokerAuthMode.SASL_SSL,
    }
)

PROTOCOL_TO_BROKER_SCHEME: Mapping[ConnectionProtocol, str] = MappingProxyType(
    {
        ConnectionProtocol.KAFKA: BrokerScheme.KAFKA.value,
    }
)


def build_broker_connection_profile(
    connection: ConnectionSpec,
    *,
    secret_provider: ConnectionSecretLookupPort | None = None,
    oauth2_token_manager: OAuth2TokenManagerPort | None = None,
    mtls_dir: Path | None = None,
    allow_plaintext_brokers: bool = False,
    protocol_scheme_map: Mapping[ConnectionProtocol, str] = PROTOCOL_TO_BROKER_SCHEME,
) -> Result[tuple[BrokerConnectionProfile, OAuthTokenProviderPort | None], DomainError]:
    """Validate an ACTIVE broker ConnectionSpec and resolve its transport profile + OAuth provider."""
    if connection.status is not ConnectionStatus.ACTIVE:
        return Result.fail(
            ValidationError(
                code="BROKER_CONNECTION_INACTIVE",
                message=(
                    f"External broker connection '{connection.slug}' is not ACTIVE "
                    f"(status={connection.status.value})."
                ),
                remediation_hint="Re-activate the broker connection before publishing or consuming.",
            )
        )
    broker_scheme = protocol_scheme_map.get(connection.protocol)
    if broker_scheme is None:
        return Result.fail(
            ValidationError(
                code="UNSUPPORTED_BROKER_SCHEME",
                message=(
                    f"Connection '{connection.slug}' uses protocol '{connection.protocol.value}', "
                    "which is not supported by the broker connection factory."
                ),
                remediation_hint="Configure a supported broker protocol (e.g. KAFKA) on the connection.",
            )
        )
    auth_res = resolve_broker_connection_auth(
        connection_id=connection.id,
        auth_type=connection.auth_type,
        secret_ref=connection.secret_ref,
        secret_provider=secret_provider,
        public_config_json=connection.public_config_json,
        mtls_dir=mtls_dir,
        mtls_cert_path=connection.mtls_cert_path,
        allow_plaintext_brokers=allow_plaintext_brokers,
    )
    if auth_res.is_err:
        return Result.fail(auth_res.unwrap_err())
    resolved_auth = auth_res.unwrap()

    oauth_provider: OAuthTokenProviderPort | None = None
    if resolved_auth.sasl_mechanism == KafkaSaslMechanism.OAUTHBEARER.value:
        if oauth2_token_manager is None or resolved_auth.oauth2_config is None:
            return Result.fail(
                TransientError(
                    code="OAUTH2_TOKEN_MANAGER_UNAVAILABLE",
                    message=(
                        f"External broker connection '{connection.slug}' requires OAUTHBEARER "
                        "but DistributedOAuth2TokenManager is not configured."
                    ),
                    remediation_hint=(
                        "Configure INTEGRENA_TOKEN_CIPHER_KEY so workers can mint OAuth2 tokens."
                    ),
                )
            )
        oauth_provider = _DistributedOAuth2KafkaTokenProvider(
            oauth2_token_manager,
            resolved_auth.oauth2_config,
        )

    try:
        profile = BrokerConnectionProfile(
            connection_id=connection.id,
            scheme=broker_scheme,
            endpoints=connection.endpoint_url,
            auth_mode=BROKER_AUTH_MODE_MAP[resolved_auth.auth_type],
            sasl_mechanism=resolved_auth.sasl_mechanism,
            username=resolved_auth.username,
            password=resolved_auth.password,
            auth_fingerprint=resolved_auth.auth_fingerprint,
            ca_file=resolved_auth.ca_file,
            cert_file=resolved_auth.cert_file,
            key_file=resolved_auth.key_file,
        )
    except ValueError as exc:
        return Result.fail(
            ValidationError(
                code="INVALID_BROKER_CONFIG",
                message=f"Invalid broker profile for '{connection.slug}': {exc}",
                remediation_hint="Verify endpoint_url, auth_type, and secret_ref on the connection.",
            )
        )
    return Result.ok((profile, oauth_provider))


class ConnectionSlugLookupPort(Protocol):
    """Minimal ISP port for resolving one ConnectionSpec by slug."""

    async def get_by_slug(self, slug: str) -> ConnectionSpec | None: ...


async def build_external_stream_consumer(
    *,
    connection_slug: str,
    topic: str,
    group_id: str,
    handler: BatchMessageHandler,
    connection_repo: ConnectionSlugLookupPort,
    broker_pool: ConnectionBrokerPool,
    secret_provider: ConnectionSecretLookupPort | None,
    oauth2_token_manager: OAuth2TokenManagerPort | None,
    mtls_dir: Path | None,
    allow_plaintext_brokers: bool,
    dlq_publisher: MessagePublisherPort | None,
    dlq_destination_uri: str | None,
    max_batch_size: int,
    max_batch_wait_ms: int,
    max_batch_bytes: int | None = None,
) -> Result[tuple[BatchConsumerPort, str], DomainError]:
    """Resolve an external broker connection by slug and build an SSRF-validated inbound consumer."""
    clean_slug = connection_slug.strip().lower()
    connection = await connection_repo.get_by_slug(clean_slug)
    if connection is None:
        return Result.fail(
            NotFoundError(
                code="BROKER_CONNECTION_NOT_FOUND",
                message=f"External broker connection '{clean_slug}' was not found.",
                remediation_hint="Register and activate the broker connection before starting the stream worker.",
            )
        )
    profile_res = build_broker_connection_profile(
        connection,
        secret_provider=secret_provider,
        oauth2_token_manager=oauth2_token_manager,
        mtls_dir=mtls_dir,
        allow_plaintext_brokers=allow_plaintext_brokers,
    )
    if profile_res.is_err:
        return Result.fail(profile_res.unwrap_err())
    profile, oauth_provider = profile_res.unwrap()
    source_uri = f"{profile.scheme}://{topic}"
    consumer_res = await broker_pool.build_consumer(
        profile,
        source_uri=source_uri,
        group_id=group_id,
        handler=handler,
        dlq_publisher=dlq_publisher,
        dlq_destination_uri=dlq_destination_uri,
        max_batch_size=max_batch_size,
        max_batch_wait_ms=max_batch_wait_ms,
        max_batch_bytes=max_batch_bytes,
        oauth_token_provider=oauth_provider,
    )
    if consumer_res.is_err:
        return Result.fail(consumer_res.unwrap_err())
    return Result.ok((consumer_res.unwrap(), source_uri))


def build_default_kafka_stream_consumer(
    *,
    bootstrap_servers: str,
    security: KafkaSecurityConfig,
    client_id: str,
    topic: str,
    group_id: str,
    handler: BatchMessageHandler,
    dlq_publisher: MessagePublisherPort | None,
    dlq_destination_uri: str,
    max_batch_size: int,
    max_batch_wait_ms: int,
    max_batch_bytes: int | None = None,
) -> Result[tuple[BatchConsumerPort, str], DomainError]:
    """Build a cell-default Kafka inbound stream consumer via BrokerTransportRegistry."""
    source_uri = f"kafka://{topic}"
    registry = BrokerTransportRegistry(
        (
            KafkaBrokerPlugin(
                bootstrap_servers=bootstrap_servers,
                security=security,
                client_id=client_id,
            ),
        )
    )
    plugin_res = registry.resolve_plugin(source_uri)
    if plugin_res.is_err:
        return Result.fail(plugin_res.unwrap_err())
    plugin, _ = plugin_res.unwrap()
    consumer = plugin.build_consumer(
        source_uri=source_uri,
        group_id=group_id,
        handler=handler,
        dlq_publisher=dlq_publisher,
        dlq_destination_uri=dlq_destination_uri,
        max_batch_size=max_batch_size,
        max_batch_wait_ms=max_batch_wait_ms,
        max_batch_bytes=max_batch_bytes,
    )
    return Result.ok((consumer, source_uri))


async def build_stream_consumer_for_trigger(
    *,
    connection_slug: str | None,
    bootstrap_servers: str,
    security: KafkaSecurityConfig,
    client_id: str,
    topic: str,
    group_id: str,
    handler: BatchMessageHandler,
    dlq_publisher: MessagePublisherPort | None,
    dlq_destination_uri: str,
    max_batch_size: int,
    max_batch_wait_ms: int,
    connection_repo: ConnectionSlugLookupPort | None,
    broker_pool: ConnectionBrokerPool | None,
    secret_provider: ConnectionSecretLookupPort | None,
    oauth2_token_manager: OAuth2TokenManagerPort | None,
    mtls_dir: Path | None,
    allow_plaintext_brokers: bool,
    max_batch_bytes: int | None = None,
) -> Result[tuple[BatchConsumerPort, str], DomainError]:
    """Select either an external ConnectionBrokerPool consumer or the default cell Kafka consumer."""
    if connection_slug is not None:
        if connection_repo is None or broker_pool is None:
            return Result.fail(
                ValidationError(
                    code="BROKER_POOL_UNAVAILABLE",
                    message="External broker stream consumers require initialized worker dependencies.",
                    remediation_hint="Initialize WorkerDependencies before binding an external stream connection.",
                )
            )
        return await build_external_stream_consumer(
            connection_slug=connection_slug,
            topic=topic,
            group_id=group_id,
            handler=handler,
            connection_repo=connection_repo,
            broker_pool=broker_pool,
            secret_provider=secret_provider,
            oauth2_token_manager=oauth2_token_manager,
            mtls_dir=mtls_dir,
            allow_plaintext_brokers=allow_plaintext_brokers,
            dlq_publisher=dlq_publisher,
            dlq_destination_uri=dlq_destination_uri,
            max_batch_size=max_batch_size,
            max_batch_wait_ms=max_batch_wait_ms,
            max_batch_bytes=max_batch_bytes,
        )
    return build_default_kafka_stream_consumer(
        bootstrap_servers=bootstrap_servers,
        security=security,
        client_id=client_id,
        topic=topic,
        group_id=group_id,
        handler=handler,
        dlq_publisher=dlq_publisher,
        dlq_destination_uri=dlq_destination_uri,
        max_batch_size=max_batch_size,
        max_batch_wait_ms=max_batch_wait_ms,
        max_batch_bytes=max_batch_bytes,
    )
