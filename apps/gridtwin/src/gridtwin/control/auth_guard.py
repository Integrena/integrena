"""Production refusal guardrail and optional constant-time Bearer token guard for GridTwin."""

from __future__ import annotations

import hmac
import os
from collections.abc import Mapping

_FORBIDDEN_PRODUCTION_ENVS: frozenset[str] = frozenset({"production", "prod"})


_PRODUCTION_ENV_VARS: tuple[str, ...] = ("GRIDTWIN_ENV", "INTEGRENA_ENV")


def assert_non_production_environment(env: Mapping[str, str] | None = None) -> None:
    """Fail closed if GridTwin is ever started in a production environment."""
    source = env if env is not None else os.environ
    for var_name in _PRODUCTION_ENV_VARS:
        raw_env = source.get(var_name, "").strip().lower()
        if raw_env in _FORBIDDEN_PRODUCTION_ENVS:
            raise RuntimeError(
                "GridTwin is strictly non-production tooling and refuses to boot when "
                f"{var_name}={raw_env!r}."
            )


def verify_admin_bearer_token(
    authorization_header: str | None,
    *,
    expected_token: str | None,
) -> bool:
    """Verify optional GRIDTWIN_ADMIN_TOKEN using constant-time hmac.compare_digest."""
    if not expected_token:
        return True
    if not authorization_header:
        return False
    scheme, _, token = authorization_header.partition(" ")
    if scheme.lower() != "bearer" or not token:
        return False
    return hmac.compare_digest(token.encode("utf-8"), expected_token.encode("utf-8"))


__all__ = ["assert_non_production_environment", "verify_admin_bearer_token"]
