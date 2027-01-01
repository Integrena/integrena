# syntax=docker/dockerfile:1.7
# Strictly NON-PRODUCTION Virtual Utility image (Shopify-style app under apps/gridtwin/).
# Excluded from release-images.yml and production Cell deployments; refuses to boot if GRIDTWIN_ENV=production.

FROM python:3.13.17-slim@sha256:d98cc29d3266e535dd9da1099688d9cb3ca4753813571e071763d17725460962 AS builder

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    UV_COMPILE_BYTECODE=1 \
    UV_LINK_MODE=copy

COPY --from=ghcr.io/astral-sh/uv:0.11.24@sha256:99ea34acedc870ba4ad11a1f540a1c04267c9f30aadc465a94406f52dfda2c36 /uv /usr/local/bin/uv

WORKDIR /app

# Copy workspace manifests first for deterministic dependency layer caching
COPY pyproject.toml uv.lock README.md ./
COPY core/platform/seedwork/pyproject.toml ./core/platform/seedwork/pyproject.toml
COPY core/platform/config/pyproject.toml ./core/platform/config/pyproject.toml
COPY core/platform/observability/pyproject.toml ./core/platform/observability/pyproject.toml
COPY core/platform/secret_store/pyproject.toml ./core/platform/secret_store/pyproject.toml
COPY core/platform/security/pyproject.toml ./core/platform/security/pyproject.toml
COPY core/platform/authz/pyproject.toml ./core/platform/authz/pyproject.toml
COPY core/platform/database/pyproject.toml ./core/platform/database/pyproject.toml
COPY core/platform/pubsub/pyproject.toml ./core/platform/pubsub/pyproject.toml
COPY core/platform/temporal/pyproject.toml ./core/platform/temporal/pyproject.toml
COPY core/platform/strace/pyproject.toml ./core/platform/strace/pyproject.toml
COPY core/platform/replay/pyproject.toml ./core/platform/replay/pyproject.toml
COPY core/platform/notification/pyproject.toml ./core/platform/notification/pyproject.toml
COPY core/platform/audit/pyproject.toml ./core/platform/audit/pyproject.toml
COPY core/platform/connections/pyproject.toml ./core/platform/connections/pyproject.toml
COPY core/platform/correlation/pyproject.toml ./core/platform/correlation/pyproject.toml
COPY core/platform/delivery_ledger/pyproject.toml ./core/platform/delivery_ledger/pyproject.toml
COPY core/platform/entity_map/pyproject.toml ./core/platform/entity_map/pyproject.toml
COPY core/platform/entity_sync/pyproject.toml ./core/platform/entity_sync/pyproject.toml
COPY core/platform/ingress/pyproject.toml ./core/platform/ingress/pyproject.toml
COPY core/platform/command_dispatch/pyproject.toml ./core/platform/command_dispatch/pyproject.toml
COPY core/platform/webhooks/pyproject.toml ./core/platform/webhooks/pyproject.toml
COPY core/platform/policies/pyproject.toml ./core/platform/policies/pyproject.toml
COPY core/platform/calendars/pyproject.toml ./core/platform/calendars/pyproject.toml
COPY core/platform/runtime/pyproject.toml ./core/platform/runtime/pyproject.toml
COPY core/platform/http_api/pyproject.toml ./core/platform/http_api/pyproject.toml
COPY core/platform/storage/pyproject.toml ./core/platform/storage/pyproject.toml
COPY core/platform/sftp/pyproject.toml ./core/platform/sftp/pyproject.toml
COPY core/platform/http_client/pyproject.toml ./core/platform/http_client/pyproject.toml
COPY core/platform/olap/pyproject.toml ./core/platform/olap/pyproject.toml
COPY core/platform/sharding/pyproject.toml ./core/platform/sharding/pyproject.toml
COPY core/platform/identity/pyproject.toml ./core/platform/identity/pyproject.toml
COPY core/control-plane/pyproject.toml ./core/control-plane/pyproject.toml
COPY connectors/pyproject.toml ./connectors/pyproject.toml
COPY solutions/energy/pyproject.toml ./solutions/energy/pyproject.toml
COPY apps/sample_saas/pyproject.toml ./apps/sample_saas/pyproject.toml
COPY apps/gridtwin/pyproject.toml ./apps/gridtwin/pyproject.toml
COPY core/services/api/pyproject.toml ./core/services/api/pyproject.toml
COPY core/services/worker/pyproject.toml ./core/services/worker/pyproject.toml

RUN --mount=type=cache,target=/root/.cache/uv \
    uv sync --frozen --package gridtwin --no-dev --no-install-workspace

# Copy ONLY GridTwin and its declared workspace dependencies (zero core/services/api, zero core/services/web, zero core/ui)
COPY core/platform/seedwork/ ./core/platform/seedwork/
COPY core/platform/config/ ./core/platform/config/
COPY core/platform/observability/ ./core/platform/observability/
COPY core/platform/secret_store/ ./core/platform/secret_store/
COPY core/platform/security/ ./core/platform/security/
COPY core/platform/authz/ ./core/platform/authz/
COPY core/platform/database/ ./core/platform/database/
COPY core/platform/pubsub/ ./core/platform/pubsub/
COPY core/platform/temporal/ ./core/platform/temporal/
COPY core/platform/strace/ ./core/platform/strace/
COPY core/platform/replay/ ./core/platform/replay/
COPY core/platform/notification/ ./core/platform/notification/
COPY core/platform/audit/ ./core/platform/audit/
COPY core/platform/connections/ ./core/platform/connections/
COPY core/platform/correlation/ ./core/platform/correlation/
COPY core/platform/delivery_ledger/ ./core/platform/delivery_ledger/
COPY core/platform/entity_map/ ./core/platform/entity_map/
COPY core/platform/entity_sync/ ./core/platform/entity_sync/
COPY core/platform/ingress/ ./core/platform/ingress/
COPY core/platform/command_dispatch/ ./core/platform/command_dispatch/
COPY core/platform/webhooks/ ./core/platform/webhooks/
COPY core/platform/policies/ ./core/platform/policies/
COPY core/platform/calendars/ ./core/platform/calendars/
COPY core/platform/runtime/ ./core/platform/runtime/
COPY core/platform/storage/ ./core/platform/storage/
COPY core/platform/sftp/ ./core/platform/sftp/
COPY core/platform/http_client/ ./core/platform/http_client/
COPY core/platform/olap/ ./core/platform/olap/
COPY connectors/ ./connectors/
COPY solutions/energy/ ./solutions/energy/
COPY apps/gridtwin/src/ ./apps/gridtwin/src/

RUN --mount=type=cache,target=/root/.cache/uv \
    uv sync --frozen --package gridtwin --no-dev --no-editable \
    && chmod -R a-w /app/.venv


FROM python:3.13.17-slim@sha256:d98cc29d3266e535dd9da1099688d9cb3ca4753813571e071763d17725460962 AS runtime

LABEL org.opencontainers.image.title="integrena-gridtwin" \
      org.opencontainers.image.description="GridTwin Non-Production Stateful Virtual Utility" \
      org.opencontainers.image.source="https://github.com/Integrena/integrena" \
      org.opencontainers.image.vendor="Integrena"

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PATH="/app/.venv/bin:$PATH"

RUN --mount=type=cache,target=/var/cache/apt,sharing=locked \
    --mount=type=cache,target=/var/lib/apt/lists,sharing=locked \
    apt-get update \
    && apt-get -o APT::Keep-Downloaded-Packages=true upgrade -y --no-install-recommends \
    && groupadd --gid 10001 integrena \
    && useradd --create-home --uid 10001 --gid 10001 integrena

WORKDIR /app

COPY --from=builder --chown=root:10001 /app/.venv /app/.venv

USER 10001:10001
# Enforce non-production fail-closed guard, package isolation, and clean app boot at image build time.
RUN python - <<'PY'
import importlib.util
import pathlib
import sys
from gridtwin.control.settings import GridTwinSettings
from gridtwin.server import create_gridtwin_app

forbidden = ("api", "http_api", "worker", "sharding", "identity", "control_plane", "sample_saas")
bad_mods = [m for m in forbidden if importlib.util.find_spec(m) is not None]
bad_dirs = [p for p in ("/app/core", "/app/apps", "/app/connectors", "/app/solutions") if pathlib.Path(p).exists()]
app = create_gridtwin_app(settings=GridTwinSettings(env="local"))
blocked = False
try:
    create_gridtwin_app(settings=GridTwinSettings(env="production"))
except RuntimeError:
    blocked = True
sys.exit(1 if bad_mods or bad_dirs or app is None or not blocked else 0)
PY

EXPOSE 9100
STOPSIGNAL SIGTERM

HEALTHCHECK --interval=30s --timeout=5s --start-period=10s --retries=3 \
    CMD ["python", "-c", "import sys, urllib.request; resp = urllib.request.urlopen('http://127.0.0.1:9100/twin/overview', timeout=3); status = resp.status; resp.close(); sys.exit(0 if status == 200 else 1)"]

CMD ["uvicorn", "gridtwin.server:create_gridtwin_app", "--factory", "--host", "0.0.0.0", "--port", "9100", "--timeout-graceful-shutdown", "15"]
