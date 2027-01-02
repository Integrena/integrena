"""Broker-agnostic connection profiles, builder ports, and hardened Kafka builder."""

from __future__ import annotations

import hashlib
import json
import os
import re
import secrets
import socket
from collections.abc import Mapping
from dataclasses import dataclass, field
from enum import StrEnum
from types import MappingProxyType
from typing import Protocol

from pubsub.adapters.kafka import KafkaBatchConsumer, KafkaMessagePublisher
from pubsub.domain import (
    BrokerScheme,
    KafkaConsumerConfig,
    KafkaProducerConfig,
    KafkaSaslMechanism,
    KafkaSecurityConfig,
    KafkaSecurityProtocol,
)
from pubsub.ports import (
    BatchConsumerPort,
    BatchMessageHandler,
    MessagePublisherPort,
    OAuthTokenProviderPort,
    SchemaValidatorPort,
)
from seedwork import DomainError, Result, TransientError, ValidationError


class BrokerAuthMode(StrEnum):
    """Broker-agnostic transport authentication modes mapped onto native wire security."""

    NONE = "NONE"
    MTLS = "MTLS"
    SASL_PLAINTEXT = "SASL_PLAINTEXT"
    SASL_SSL = "SASL_SSL"


_KAFKA_PROTOCOL_MAP: Mapping[BrokerAuthMode, KafkaSecurityProtocol] = MappingProxyType(
    {
        BrokerAuthMode.NONE: KafkaSecurityProtocol.PLAINTEXT,
        BrokerAuthMode.MTLS: KafkaSecurityProtocol.SSL,
        BrokerAuthMode.SASL_PLAINTEXT: KafkaSecurityProtocol.SASL_PLAINTEXT,
        BrokerAuthMode.SASL_SSL: KafkaSecurityProtocol.SASL_SSL,
    }
)


@dataclass(frozen=True)
class BrokerConnectionProfile:
    """Validated, broker-agnostic external connection profile (zero secrets in repr)."""

    connection_id: str
    scheme: str
    endpoints: str
    auth_mode: BrokerAuthMode = BrokerAuthMode.NONE
    sasl_mechanism: str | None = None
    username: str | None = None
    password: str | None = field(default=None, repr=False)
    auth_fingerprint: str | None = field(default=None, repr=False)
    ca_file: str | None = None
    cert_file: str | None = None
    key_file: str | None = None
    key_password: str | None = field(default=None, repr=False)
    client_id_prefix: str = "integrena-ext"

    def __post_init__(self) -> None:
        clean_id = self.connection_id.strip()
        clean_scheme = self.scheme.strip().lower()
        clean_endpoints = self.endpoints.strip()
        clean_prefix = self.client_id_prefix.strip()
        if not clean_id:
            raise ValueError("BrokerConnectionProfile.connection_id must be non-empty")
        if not clean_scheme:
            raise ValueError("BrokerConnectionProfile.scheme must be non-empty")
        if not clean_endpoints:
            raise ValueError("BrokerConnectionProfile.endpoints must be non-empty")
        if not clean_prefix:
            raise ValueError("BrokerConnectionProfile.client_id_prefix must be non-empty")
        object.__setattr__(self, "connection_id", clean_id)
        object.__setattr__(self, "scheme", clean_scheme)
        object.__setattr__(self, "endpoints", clean_endpoints)
        object.__setattr__(self, "client_id_prefix", clean_prefix)
        if self.sasl_mechanism is not None:
            norm_mech = self.sasl_mechanism.strip().upper()
            object.__setattr__(self, "sasl_mechanism", norm_mech or None)

    @property
    def config_fingerprint(self) -> str:
        """SHA-256 over canonical JSON serialization of all connection/auth/secret fields."""
        canonical = json.dumps(
            {
                "scheme": self.scheme,
                "endpoints": self.endpoints,
                "auth_mode": self.auth_mode.value,
                "sasl_mechanism": self.sasl_mechanism,
                "username": self.username,
                "password": self.password,
                "auth_fingerprint": self.auth_fingerprint,
                "ca_file": self.ca_file,
                "cert_file": self.cert_file,
                "key_file": self.key_file,
                "key_password": self.key_password,
                "client_id_prefix": self.client_id_prefix,
            },
            separators=(",", ":"),
            sort_keys=True,
        )
        return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


class BrokerConnectionBuilderPort(Protocol):
    """Open-Closed plugin translating BrokerConnectionProfile -> publisher / consumer."""

    @property
    def scheme(self) -> str: ...

    def build_publisher(
        self,
        profile: BrokerConnectionProfile,
        *,
        schema_validator: SchemaValidatorPort | None = None,
        oauth_token_provider: OAuthTokenProviderPort | None = None,
    ) -> Result[MessagePublisherPort, DomainError]: ...

    def build_consumer(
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
    ) -> Result[BatchConsumerPort, DomainError]: ...


def _unique_external_client_id(prefix: str, connection_id: str) -> str:
    host = socket.gethostname().strip()[:24] or "worker"
    conn_short = re.sub(r"[^A-Za-z0-9_-]+", "", connection_id)[:24] or "conn"
    return f"{prefix}-{conn_short}-{host}-{os.getpid()}-{secrets.token_hex(3)}"


def _build_kafka_security_from_profile(
    profile: BrokerConnectionProfile,
    *,
    oauth_token_provider: OAuthTokenProviderPort | None,
) -> Result[KafkaSecurityConfig, DomainError]:
    protocol = _KAFKA_PROTOCOL_MAP[profile.auth_mode]
    sasl_mech: KafkaSaslMechanism | None = None
    if profile.sasl_mechanism is not None:
        try:
            sasl_mech = KafkaSaslMechanism(profile.sasl_mechanism)
        except ValueError:
            return Result.fail(
                ValidationError(
                    code="INVALID_BROKER_CONFIG",
                    message=f"Unsupported Kafka SASL mechanism '{profile.sasl_mechanism}'.",
                    remediation_hint="Use PLAIN, SCRAM-SHA-256, SCRAM-SHA-512, or OAUTHBEARER.",
                )
            )
    if sasl_mech is KafkaSaslMechanism.OAUTHBEARER and oauth_token_provider is None:
        return Result.fail(
            TransientError(
                code="OAUTH2_TOKEN_MANAGER_UNAVAILABLE",
                message=(
                    f"Connection '{profile.connection_id}' requires OAUTHBEARER but no "
                    "OAuthTokenProviderPort is configured."
                ),
                remediation_hint=(
                    "Configure INTEGRENA_TOKEN_CIPHER_KEY so workers can mint OAUTHBEARER tokens."
                ),
            )
        )
    if profile.auth_mode is BrokerAuthMode.MTLS and (not profile.cert_file or not profile.key_file):
        return Result.fail(
            ValidationError(
                code="INVALID_BROKER_CONFIG",
                message=(
                    f"Connection '{profile.connection_id}' uses MTLS but cert_file/key_file are missing."
                ),
                remediation_hint="Mount client.crt and client.key in INTEGRENA_MTLS_DIR.",
            )
        )
    try:
        security = KafkaSecurityConfig(
            protocol=protocol,
            sasl_mechanism=sasl_mech,
            sasl_username=profile.username,
            sasl_password=profile.password,
            ca_file=profile.ca_file,
            cert_file=profile.cert_file,
            key_file=profile.key_file,
            key_password=profile.key_password,
            check_hostname=True,
        )
    except ValueError as exc:
        return Result.fail(
            ValidationError(
                code="INVALID_BROKER_CONFIG",
                message=f"Invalid Kafka security profile for '{profile.connection_id}': {exc}",
                remediation_hint="Verify auth_mode, SASL mechanism, and mounted TLS bundle.",
            )
        )
    return Result.ok(security)


class KafkaConnectionBuilder(BrokerConnectionBuilderPort):
    """Hardened Kafka connection builder translating BrokerConnectionProfile -> librdkafka."""

    @property
    def scheme(self) -> str:
        return BrokerScheme.KAFKA.value

    def build_publisher(
        self,
        profile: BrokerConnectionProfile,
        *,
        schema_validator: SchemaValidatorPort | None = None,
        oauth_token_provider: OAuthTokenProviderPort | None = None,
    ) -> Result[MessagePublisherPort, DomainError]:
        sec_res = _build_kafka_security_from_profile(
            profile,
            oauth_token_provider=oauth_token_provider,
        )
        if sec_res.is_err:
            return Result.fail(sec_res.unwrap_err())
        try:
            prod_cfg = KafkaProducerConfig(
                bootstrap_servers=profile.endpoints,
                client_id=_unique_external_client_id(
                    profile.client_id_prefix, profile.connection_id
                ),
                security=sec_res.unwrap(),
            )
        except ValueError as exc:
            return Result.fail(
                ValidationError(
                    code="INVALID_BROKER_CONFIG",
                    message=f"Invalid Kafka producer config for '{profile.connection_id}': {exc}",
                    remediation_hint="Verify bootstrap_servers and security parameters.",
                )
            )
        return Result.ok(
            KafkaMessagePublisher(
                prod_cfg,
                schema_validator=schema_validator,
                oauth_token_provider=oauth_token_provider,
            )
        )

    def build_consumer(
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
        sec_res = _build_kafka_security_from_profile(
            profile,
            oauth_token_provider=oauth_token_provider,
        )
        if sec_res.is_err:
            return Result.fail(sec_res.unwrap_err())
        try:
            cons_cfg = KafkaConsumerConfig(
                bootstrap_servers=profile.endpoints,
                group_id=group_id,
                client_id=_unique_external_client_id(
                    profile.client_id_prefix, profile.connection_id
                ),
                max_batch_size=max_batch_size,
                max_batch_wait_ms=max_batch_wait_ms,
                max_batch_bytes=max_batch_bytes,
                dlq_destination_uri=dlq_destination_uri,
                security=sec_res.unwrap(),
            )
            consumer = KafkaBatchConsumer(
                cons_cfg,
                source_uri=source_uri,
                handler=handler,
                dlq_publisher=dlq_publisher,
                oauth_token_provider=oauth_token_provider,
            )
        except ValueError as exc:
            return Result.fail(
                ValidationError(
                    code="INVALID_BROKER_CONFIG",
                    message=f"Invalid Kafka consumer config for '{profile.connection_id}': {exc}",
                    remediation_hint="Verify source_uri, group_id, bootstrap_servers, and auth config.",
                )
            )
        return Result.ok(consumer)
