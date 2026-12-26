"""Typed Energy DisconnectPolicy adapter over generic platform/policies."""

from __future__ import annotations

from sqlalchemy.ext.asyncio import AsyncSession

from energy.domain.models import (
    DisconnectPolicy,
    DisconnectPolicyRepositoryPort,
)
from energy.domain.policies.remote_disconnect import ENERGY_REMOTE_DISCONNECT_POLICY_TYPE
from policies import Policy, SqlAlchemyPolicyRepository
from seedwork import ConflictError, DomainError, Result


def _generic_policy_to_disconnect(policy: Policy) -> DisconnectPolicy:
    parsed = DisconnectPolicy.from_config_dict(
        policy.config_json,
        policy_key=policy.policy_key,
        policy_id=policy.id,
        updated_by=policy.updated_by,
        now_utc=policy.updated_at_utc,
    )
    if parsed.is_err:
        raise ValueError(
            f"Corrupted remote disconnect policy '{policy.policy_key}': {parsed.unwrap_err().message}"
        )
    return parsed.unwrap()


class SqlAlchemyDisconnectPolicyRepository(DisconnectPolicyRepositoryPort):
    """Typed Energy adapter reading/writing remote disconnect policies in generic `policies` table."""

    def __init__(self, session: AsyncSession) -> None:
        self._session = session
        self._policies = SqlAlchemyPolicyRepository(session)

    async def get_policy(
        self, policy_key: str = "credit_disconnect_default"
    ) -> DisconnectPolicy | None:
        generic = await self._policies.get_by_key(policy_key)
        if (
            generic is None
            or generic.policy_type != ENERGY_REMOTE_DISCONNECT_POLICY_TYPE
            or not generic.is_active
        ):
            return None
        return _generic_policy_to_disconnect(generic)

    async def save_policy(self, policy: DisconnectPolicy) -> Result[DisconnectPolicy, DomainError]:
        existing_res = await self._policies.get_by_id_or_key_for_update(
            policy_id=policy.id,
            policy_key=policy.policy_key,
        )
        if existing_res.is_err:
            return Result.fail(existing_res.unwrap_err())
        existing = existing_res.unwrap()
        if existing is None:
            created_res = Policy.create(
                policy_id=policy.id,
                policy_key=policy.policy_key,
                name=policy.policy_key.replace("_", " ").replace("-", " ").title(),
                policy_type=ENERGY_REMOTE_DISCONNECT_POLICY_TYPE,
                config_json=policy.to_config_dict(),
                updated_by=policy.updated_by,
                now_utc=policy.updated_at_utc,
            )
            if created_res.is_err:
                return Result.fail(created_res.unwrap_err())
            target = created_res.unwrap()
        else:
            if existing.policy_type != ENERGY_REMOTE_DISCONNECT_POLICY_TYPE:
                return Result.fail(
                    ConflictError(
                        code="POLICY_TYPE_MISMATCH",
                        message=(
                            f"Policy '{existing.policy_key}' has policy_type "
                            f"'{existing.policy_type}', not '{ENERGY_REMOTE_DISCONNECT_POLICY_TYPE}'."
                        ),
                        remediation_hint="Use a distinct policy_key for remote disconnect policies.",
                    )
                )
            if existing.policy_key != policy.policy_key:
                return Result.fail(
                    ConflictError(
                        code="DISCONNECT_POLICY_KEY_IMMUTABLE",
                        message=(
                            f"Disconnect policy '{existing.id}' already uses policy_key "
                            f"'{existing.policy_key}' and cannot be renamed to '{policy.policy_key}'."
                        ),
                        remediation_hint="Create a new policy for a distinct policy_key.",
                    )
                )
            if not existing.is_active:
                return Result.fail(
                    ConflictError(
                        code="POLICY_INACTIVE",
                        message=f"Disconnect policy '{existing.policy_key}' is inactive and cannot be updated.",
                        remediation_hint="Reactivate the policy explicitly via the generic Policy Registry before updating.",
                    )
                )
            upd_res = existing.update(
                config_json=policy.to_config_dict(),
                updated_by=policy.updated_by,
                now_utc=policy.updated_at_utc,
            )
            if upd_res.is_err:
                return Result.fail(upd_res.unwrap_err())
            target = upd_res.unwrap()

        saved_res = await self._policies.save(target)
        if saved_res.is_err:
            return Result.fail(saved_res.unwrap_err())
        return Result.ok(_generic_policy_to_disconnect(saved_res.unwrap()))
