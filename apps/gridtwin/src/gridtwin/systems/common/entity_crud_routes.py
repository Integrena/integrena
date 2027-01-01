"""Reusable FastAPI entity CRUD routes & multi-host ASGI router for GridTwin app-to-app sync."""

from __future__ import annotations

from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from types import TracebackType
from urllib.parse import urlsplit

from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse

from gridtwin.systems.common.asgi_transport import AsgiHttpClientAdapter
from http_client import HttpResponseSnapshot
from seedwork import DomainError, JsonDict, Result, ValidationError


@dataclass
class EntityCrudStore:
    """In-memory state for one GridTwin app's entity CRUD endpoints (supports fault injection)."""

    app_slug: str
    id_prefix: str
    records: dict[str, JsonDict] = field(default_factory=dict)
    deleted_ids: set[str] = field(default_factory=set)
    idempotency_to_id: dict[str, str] = field(default_factory=dict)
    received_headers: list[dict[str, str]] = field(default_factory=list)
    fail_status_code: int | None = None
    _seq: int = 0

    def next_external_id(self) -> str:
        self._seq += 1
        return f"{self.id_prefix}-{self._seq:04d}"


def mount_entity_crud_routes(
    app: FastAPI,
    *,
    app_slug: str,
    base_path: str,
    id_prefix: str,
    store: EntityCrudStore | None = None,
) -> EntityCrudStore:
    """Mount idempotent POST/PATCH/DELETE/GET CRUD endpoints on a GridTwin simulator app."""
    clean_path = "/" + base_path.strip("/")
    crud_store = (
        store if store is not None else EntityCrudStore(app_slug=app_slug, id_prefix=id_prefix)
    )

    def _record_headers(request: Request) -> None:
        crud_store.received_headers.append({k.lower(): v for k, v in request.headers.items()})

    def _maybe_fault() -> JSONResponse | None:
        if crud_store.fail_status_code is not None:
            return JSONResponse(
                status_code=crud_store.fail_status_code,
                content={
                    "error": f"INJECTED_HTTP_{crud_store.fail_status_code}",
                    "app": app_slug,
                },
            )
        return None

    @app.post(clean_path)
    async def create_entity(request: Request) -> JSONResponse:
        _record_headers(request)
        fault = _maybe_fault()
        if fault is not None:
            return fault
        raw: object = await request.json()
        body: JsonDict = {str(k): v for k, v in raw.items()} if isinstance(raw, dict) else {}
        idem_key = request.headers.get("idempotency-key", "").strip()
        if idem_key and idem_key in crud_store.idempotency_to_id:
            ext_id = crud_store.idempotency_to_id[idem_key]
            return JSONResponse(
                status_code=200,
                content={
                    "id": ext_id,
                    "external_id": ext_id,
                    "app": app_slug,
                    "deduplicated": True,
                    "fields": crud_store.records.get(ext_id, {}),
                },
            )
        ext_id = crud_store.next_external_id()
        crud_store.records[ext_id] = dict(body)
        crud_store.deleted_ids.discard(ext_id)
        if idem_key:
            crud_store.idempotency_to_id[idem_key] = ext_id
        return JSONResponse(
            status_code=201,
            content={"id": ext_id, "external_id": ext_id, "app": app_slug, "fields": body},
        )

    @app.patch(f"{clean_path}/{{external_id}}")
    async def update_entity(external_id: str, request: Request) -> JSONResponse:
        _record_headers(request)
        fault = _maybe_fault()
        if fault is not None:
            return fault
        raw: object = await request.json()
        body: JsonDict = {str(k): v for k, v in raw.items()} if isinstance(raw, dict) else {}
        existing: JsonDict = crud_store.records.get(external_id, {})
        merged: JsonDict = {**existing, **body}
        crud_store.records[external_id] = merged
        crud_store.deleted_ids.discard(external_id)
        return JSONResponse(
            status_code=200,
            content={
                "id": external_id,
                "external_id": external_id,
                "app": app_slug,
                "fields": merged,
            },
        )

    @app.delete(f"{clean_path}/{{external_id}}")
    async def delete_entity(external_id: str, request: Request) -> JSONResponse:
        _record_headers(request)
        fault = _maybe_fault()
        if fault is not None:
            return fault
        crud_store.deleted_ids.add(external_id)
        return JSONResponse(
            status_code=200,
            content={
                "id": external_id,
                "external_id": external_id,
                "app": app_slug,
                "deleted": True,
            },
        )

    @app.get(f"{clean_path}/{{external_id}}")
    async def get_entity(external_id: str) -> JSONResponse:
        if external_id not in crud_store.records:
            return JSONResponse(status_code=404, content={"error": "NOT_FOUND"})
        return JSONResponse(
            status_code=200,
            content={
                "id": external_id,
                "external_id": external_id,
                "deleted": external_id in crud_store.deleted_ids,
                "fields": crud_store.records[external_id],
            },
        )

    @app.get(clean_path)
    async def list_entities() -> JSONResponse:
        return JSONResponse(
            status_code=200,
            content={
                "app": app_slug,
                "items": [
                    {
                        "id": ext_id,
                        "deleted": ext_id in crud_store.deleted_ids,
                        "fields": fields,
                    }
                    for ext_id, fields in crud_store.records.items()
                ],
            },
        )

    return crud_store


def create_entity_crud_app(
    *, app_slug: str, base_path: str, id_prefix: str
) -> tuple[FastAPI, EntityCrudStore]:
    """Build a standalone GridTwin ASGI app with standard CRUD endpoints (e.g. Consumer Portal)."""
    app = FastAPI(title=f"GridTwin {app_slug}")
    store = mount_entity_crud_routes(
        app, app_slug=app_slug, base_path=base_path, id_prefix=id_prefix
    )
    return app, store


class MultiHostAsgiHttpClient:
    """Zero-socket HttpClientPort dispatching requests across multiple GridTwin FastAPI apps."""

    def __init__(self, apps_by_origin: Mapping[str, FastAPI]) -> None:
        self._adapters: dict[str, AsgiHttpClientAdapter] = {
            origin.rstrip("/"): AsgiHttpClientAdapter(app, base_url=origin.rstrip("/"))
            for origin, app in apps_by_origin.items()
        }

    async def __aenter__(self) -> MultiHostAsgiHttpClient:
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: TracebackType | None,
    ) -> None:
        await self.aclose()

    async def aclose(self) -> None:
        for adapter in self._adapters.values():
            await adapter.aclose()

    async def request(
        self,
        method: str,
        url: str,
        *,
        headers: Mapping[str, str] | None = None,
        json_body: JsonDict | None = None,
        content: bytes | None = None,
        content_factory: Callable[[], bytes] | None = None,
        params: Mapping[str, str] | None = None,
    ) -> Result[HttpResponseSnapshot, DomainError]:
        parsed = urlsplit(url)
        origin = f"{parsed.scheme}://{parsed.netloc}".rstrip("/")
        adapter = self._adapters.get(origin)
        if adapter is None:
            return Result.fail(
                ValidationError(
                    code="GRIDTWIN_UNKNOWN_ORIGIN",
                    message=f"No GridTwin ASGI app registered for origin '{origin}'.",
                    remediation_hint="Register the target app origin in MultiHostAsgiHttpClient.",
                )
            )
        return await adapter.request(
            method,
            url,
            headers=headers,
            json_body=json_body,
            content=content,
            content_factory=content_factory,
            params=params,
        )


__all__ = [
    "EntityCrudStore",
    "MultiHostAsgiHttpClient",
    "create_entity_crud_app",
    "mount_entity_crud_routes",
]
