"""API Composition-Root adapters for live Kafka topic and Object-Storage path inspection."""

from __future__ import annotations

import posixpath
from pathlib import Path
from types import MappingProxyType
from urllib.parse import urlparse

from connections import (
    ConnectionAuthType,
    ConnectionProtocol,
    ConnectionSpec,
    InspectedMessageSampleDto,
    InspectedPathEntryDto,
    InspectedTopicDto,
    PathInspectionResult,
    TopicInspectionResult,
    matches_filename_glob,
    resolve_broker_connection_auth,
    validate_connection_endpoint_format,
    validate_filename_glob,
    validate_inspection_directory,
)
from http_client import DistributedOAuth2Config, OAuth2TokenManagerPort
from pubsub import (
    KafkaBrokerTopicInspector,
    KafkaSaslMechanism,
    KafkaSecurityConfig,
    KafkaSecurityProtocol,
    OAuthBearerToken,
    OAuthTokenProviderPort,
    validate_broker_endpoints_ssrf,
)
from secret_store import SecretProviderPort
from security import SsrfPolicy
from seedwork import DomainError, Result, TransientError, ValidationError
from storage import ObjectStoragePort

_AUTH_TO_KAFKA_PROTOCOL: MappingProxyType[ConnectionAuthType, KafkaSecurityProtocol] = (
    MappingProxyType(
        {
            ConnectionAuthType.NONE: KafkaSecurityProtocol.PLAINTEXT,
            ConnectionAuthType.MTLS: KafkaSecurityProtocol.SSL,
            ConnectionAuthType.SASL_PLAINTEXT: KafkaSecurityProtocol.SASL_PLAINTEXT,
            ConnectionAuthType.SASL_SSL: KafkaSecurityProtocol.SASL_SSL,
        }
    )
)


class _OAuth2BrokerTokenProvider:
    """Bridges OAuth2TokenManagerPort onto Kafka OAUTHBEARER inspection callbacks."""

    def __init__(
        self,
        *,
        token_manager: OAuth2TokenManagerPort,
        oauth2_config: DistributedOAuth2Config,
    ) -> None:
        self._token_manager = token_manager
        self._oauth2_config = oauth2_config

    async def token(self) -> OAuthBearerToken:
        res = await self._token_manager.get_valid_token(self._oauth2_config)
        if res.is_err:
            err = res.unwrap_err()
            raise RuntimeError(f"OAuth2 broker token exchange failed ({err.code}): {err.message}")
        tok = res.unwrap()
        return OAuthBearerToken(
            access_token=tok.access_token,
            expires_at_epoch=tok.expires_at_utc.timestamp(),
        )


def _build_kafka_security_for_connection(
    connection: ConnectionSpec,
    *,
    secret_provider: SecretProviderPort | None,
    oauth2_token_manager: OAuth2TokenManagerPort | None,
    mtls_dir: Path | None,
) -> Result[tuple[KafkaSecurityConfig | None, OAuthTokenProviderPort | None], DomainError]:
    if connection.auth_type is ConnectionAuthType.NONE:
        return Result.ok((None, None))
    auth_res = resolve_broker_connection_auth(
        connection_id=connection.id,
        auth_type=connection.auth_type,
        secret_ref=connection.secret_ref,
        public_config_json=connection.public_config_json,
        secret_provider=secret_provider,
        mtls_cert_path=connection.mtls_cert_path,
        mtls_dir=mtls_dir,
    )
    if auth_res.is_err:
        return Result.fail(auth_res.unwrap_err())
    resolved = auth_res.unwrap()
    protocol = _AUTH_TO_KAFKA_PROTOCOL.get(resolved.auth_type)
    if protocol is None:
        return Result.fail(
            ValidationError(
                code="INVALID_BROKER_SECURITY_CONFIG",
                message=f"Unsupported Kafka auth_type '{resolved.auth_type.value}'.",
                remediation_hint="Use NONE, MTLS, SASL_PLAINTEXT, or SASL_SSL for Kafka connections.",
            )
        )
    sasl_mech: KafkaSaslMechanism | None = None
    if resolved.sasl_mechanism is not None:
        try:
            sasl_mech = KafkaSaslMechanism(resolved.sasl_mechanism)
        except ValueError:
            return Result.fail(
                ValidationError(
                    code="INVALID_BROKER_SECURITY_CONFIG",
                    message=f"Unsupported SASL mechanism '{resolved.sasl_mechanism}'.",
                    remediation_hint="Use PLAIN, SCRAM-SHA-256, SCRAM-SHA-512, or OAUTHBEARER.",
                )
            )
    oauth_provider: OAuthTokenProviderPort | None = None
    if sasl_mech is KafkaSaslMechanism.OAUTHBEARER:
        if resolved.oauth2_config is None:
            return Result.fail(
                ValidationError(
                    code="INVALID_BROKER_SECURITY_CONFIG",
                    message="OAUTHBEARER broker connection is missing OAuth2 client-credentials config.",
                    remediation_hint="Store token_url, client_id, and client_secret in secret_store.",
                )
            )
        if oauth2_token_manager is None:
            return Result.fail(
                TransientError(
                    code="OAUTH2_TOKEN_MANAGER_UNAVAILABLE",
                    message="OAuth2 token manager is not configured on this API runtime for OAUTHBEARER inspection.",
                    remediation_hint="Configure token encryption key so DistributedOAuth2TokenManager is active.",
                )
            )
        oauth_provider = _OAuth2BrokerTokenProvider(
            token_manager=oauth2_token_manager,
            oauth2_config=resolved.oauth2_config,
        )
    return Result.ok(
        (
            KafkaSecurityConfig(
                protocol=protocol,
                sasl_mechanism=sasl_mech,
                sasl_username=resolved.username,
                sasl_password=resolved.password,
                ca_file=resolved.ca_file,
                cert_file=resolved.cert_file,
                key_file=resolved.key_file,
            ),
            oauth_provider,
        )
    )


class KafkaConnectionTopicInspector:
    """Implements connections.TopicInspectionPort with single-pass broker metadata & peek."""

    def __init__(
        self,
        *,
        inspector: KafkaBrokerTopicInspector | None = None,
        secret_provider: SecretProviderPort | None = None,
        oauth2_token_manager: OAuth2TokenManagerPort | None = None,
        ssrf_policy: SsrfPolicy | None = None,
        mtls_dir: Path | None = None,
    ) -> None:
        self._inspector = inspector or KafkaBrokerTopicInspector()
        self._secrets = secret_provider
        self._oauth2_tokens = oauth2_token_manager
        self._ssrf_policy = ssrf_policy
        self._mtls_dir = mtls_dir

    async def inspect_topics(
        self,
        connection: ConnectionSpec,
        *,
        peek_topic: str | None = None,
        peek_limit: int = 0,
    ) -> Result[TopicInspectionResult, DomainError]:
        fmt_res = validate_connection_endpoint_format(
            ConnectionProtocol.KAFKA, connection.endpoint_url
        )
        if fmt_res.is_err:
            return Result.fail(fmt_res.unwrap_err())
        brokers = fmt_res.unwrap()

        if self._ssrf_policy is not None:
            ssrf_res = await validate_broker_endpoints_ssrf(brokers, policy=self._ssrf_policy)
            if ssrf_res.is_err:
                return Result.fail(ssrf_res.unwrap_err())

        sec_res = _build_kafka_security_for_connection(
            connection,
            secret_provider=self._secrets,
            oauth2_token_manager=self._oauth2_tokens,
            mtls_dir=self._mtls_dir,
        )
        if sec_res.is_err:
            return Result.fail(sec_res.unwrap_err())
        security_cfg, oauth_provider = sec_res.unwrap()

        outcome_res = await self._inspector.inspect(
            bootstrap_servers=brokers,
            security_config=security_cfg,
            oauth_token_provider=oauth_provider,
            peek_topic=peek_topic,
            peek_limit=peek_limit,
        )
        if outcome_res.is_err:
            return Result.fail(outcome_res.unwrap_err())
        outcome = outcome_res.unwrap()
        return Result.ok(
            TopicInspectionResult(
                topics=tuple(
                    InspectedTopicDto(
                        topic=t.name,
                        partition_count=t.partition_count,
                    )
                    for t in outcome.topics
                ),
                samples=tuple(
                    InspectedMessageSampleDto(
                        topic=s.topic,
                        partition=s.partition,
                        offset=s.offset,
                        timestamp_utc=s.timestamp_utc,
                        key=s.key,
                        payload_preview=s.payload_preview,
                        truncated=s.truncated,
                    )
                    for s in outcome.samples
                ),
            )
        )


def _extract_connection_base_prefix(connection: ConnectionSpec) -> Result[str, DomainError]:
    raw_cfg_prefix = connection.public_config_json.get("storage_prefix")
    if isinstance(raw_cfg_prefix, str) and raw_cfg_prefix.strip():
        return validate_inspection_directory(raw_cfg_prefix)
    endpoint = connection.endpoint_url.strip()
    if "://" in endpoint:
        parsed = urlparse(endpoint)
        if parsed.path and parsed.path.strip("/"):
            return validate_inspection_directory(parsed.path)
    return Result.ok("")


class ObjectStoragePathInspector:
    """Implements connections.PathInspectionPort over cell ObjectStoragePort with CWE-22 guard."""

    def __init__(self, *, object_storage: ObjectStoragePort | None) -> None:
        self._storage = object_storage

    async def list_paths(
        self,
        connection: ConnectionSpec,
        *,
        directory: str,
        glob_pattern: str = "*",
        limit: int = 50,
    ) -> Result[PathInspectionResult, DomainError]:
        if self._storage is None:
            return Result.fail(
                TransientError(
                    code="PATH_INSPECTOR_STORAGE_UNAVAILABLE",
                    message="Object storage is not configured on this runtime for path inspection.",
                    remediation_hint="Wire ObjectStoragePort on ApiRuntime before inspecting drop paths.",
                )
            )
        dir_res = validate_inspection_directory(directory)
        if dir_res.is_err:
            return Result.fail(dir_res.unwrap_err())
        clean_dir = dir_res.unwrap()

        glob_res = validate_filename_glob(glob_pattern)
        if glob_res.is_err:
            return Result.fail(glob_res.unwrap_err())
        clean_glob = glob_res.unwrap()

        base_res = _extract_connection_base_prefix(connection)
        if base_res.is_err:
            return Result.fail(base_res.unwrap_err())
        base_prefix = base_res.unwrap()

        if base_prefix and clean_dir:
            effective_prefix = f"{base_prefix}/{clean_dir}"
        else:
            effective_prefix = base_prefix or clean_dir

        capped_limit = max(1, min(limit, 250))
        objs_res = await self._storage.list_objects(effective_prefix, limit=capped_limit)
        if objs_res.is_err:
            return Result.fail(objs_res.unwrap_err())

        entries: list[InspectedPathEntryDto] = []
        matched_count = 0
        for obj in objs_res.unwrap():
            is_dir = obj.path.endswith("/")
            basename = posixpath.basename(obj.path.rstrip("/"))
            if not basename:
                continue
            matches = matches_filename_glob(obj.path, filename_glob=clean_glob)
            if matches:
                matched_count += 1
            entries.append(
                InspectedPathEntryDto(
                    path=obj.path,
                    name=basename,
                    size_bytes=obj.size_bytes,
                    modified_at_utc=obj.last_modified_utc,
                    is_directory=is_dir,
                    matches_glob=matches,
                )
            )
        return Result.ok(
            PathInspectionResult(
                directory=effective_prefix or "/",
                glob_pattern=clean_glob,
                entries=tuple(entries),
                matched_count=matched_count,
            )
        )


__all__ = [
    "KafkaConnectionTopicInspector",
    "ObjectStoragePathInspector",
]
