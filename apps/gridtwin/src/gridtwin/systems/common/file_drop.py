"""Concrete FileDropPort adapters: LocalDirectoryFileDrop (SFTP drop dir), ObstoreBronzeFileDrop & InMemory."""

from __future__ import annotations

import asyncio
import os
import tempfile
import threading
from pathlib import Path

from gridtwin.domain.ports import FileDropReceipt
from seedwork import DomainError, Result, ValidationError
from storage.ports import ObjectStoragePort


def validate_relative_drop_path(relative_path: str) -> Result[str, DomainError]:
    """Validate a relative Bronze file path, blocking absolute paths and traversal segments."""
    cleaned = relative_path.strip()
    if not cleaned or "\x00" in cleaned or "\\" in cleaned:
        return Result.fail(
            ValidationError(
                code="INVALID_DROP_PATH",
                message="relative_path must be non-empty and free of NUL or backslash characters.",
                remediation_hint="Provide a clean forward-slash relative path like 'landis_gyr/batch.csv'.",
            )
        )
    if cleaned.startswith("/"):
        return Result.fail(
            ValidationError(
                code="ABSOLUTE_DROP_PATH_FORBIDDEN",
                message=f"relative_path '{cleaned}' must not start with '/'.",
                remediation_hint="Provide a relative path inside the configured drop root.",
            )
        )
    segments = [seg for seg in cleaned.split("/") if seg]
    if not segments or any(seg in (".", "..") for seg in segments):
        return Result.fail(
            ValidationError(
                code="PATH_TRAVERSAL_BLOCKED",
                message=f"relative_path '{cleaned}' contains forbidden traversal segments.",
                remediation_hint="Remove '.' and '..' segments from relative_path.",
            )
        )
    return Result.ok("/".join(segments))


class LocalDirectoryFileDrop:
    """FileDropPort writing authentic vendor Bronze files atomically inside a jailed root directory."""

    def __init__(self, root_dir: Path) -> None:
        self._root_dir = root_dir.resolve()

    @property
    def root_dir(self) -> Path:
        return self._root_dir

    def _write_sync(
        self,
        clean_rel: str,
        payload_bytes: bytes,
        content_type: str,
    ) -> Result[FileDropReceipt, DomainError]:
        try:
            self._root_dir.mkdir(parents=True, exist_ok=True)
            resolved_root = self._root_dir.resolve(strict=True)
            dest = (resolved_root / clean_rel).resolve()
            if not dest.is_relative_to(resolved_root):
                return Result.fail(
                    ValidationError(
                        code="PATH_TRAVERSAL_BLOCKED",
                        message="Resolved file drop path escapes configured root_dir.",
                        remediation_hint="Use a relative path strictly inside GRIDTWIN_SFTP_DROP_DIR.",
                    )
                )
            dest.parent.mkdir(parents=True, exist_ok=True)
            fd, tmp_name = tempfile.mkstemp(
                prefix=f".{dest.name}.",
                suffix=".tmp",
                dir=str(dest.parent),
            )
            try:
                with os.fdopen(fd, "wb") as handle:
                    handle.write(payload_bytes)
                    handle.flush()
                    os.fsync(handle.fileno())
                os.replace(tmp_name, dest)
            except BaseException:
                if os.path.exists(tmp_name):
                    os.unlink(tmp_name)
                raise
        except (OSError, RuntimeError) as exc:
            return Result.fail(
                ValidationError(
                    code="FILE_DROP_WRITE_FAILED",
                    message=f"Failed to write Bronze drop '{clean_rel}': {exc}",
                    remediation_hint="Verify GRIDTWIN_SFTP_DROP_DIR permissions and disk space.",
                )
            )
        return Result.ok(
            FileDropReceipt(
                uri=f"file://{dest}",
                bytes_written=len(payload_bytes),
                content_type=content_type,
            )
        )

    async def drop_file(
        self,
        *,
        relative_path: str,
        payload_bytes: bytes,
        content_type: str = "application/octet-stream",
    ) -> Result[FileDropReceipt, DomainError]:
        path_res = validate_relative_drop_path(relative_path)
        if path_res.is_err:
            return Result.fail(path_res.unwrap_err())
        return await asyncio.to_thread(
            self._write_sync,
            path_res.unwrap(),
            payload_bytes,
            content_type,
        )


class ObstoreBronzeFileDrop:
    """FileDropPort adapter writing authentic vendor Bronze batches to any ObjectStoragePort."""

    def __init__(self, storage: ObjectStoragePort, *, prefix: str = "") -> None:
        self._storage = storage
        self._prefix = prefix.strip().strip("/")

    async def drop_file(
        self,
        *,
        relative_path: str,
        payload_bytes: bytes,
        content_type: str = "application/octet-stream",
    ) -> Result[FileDropReceipt, DomainError]:
        path_res = validate_relative_drop_path(relative_path)
        if path_res.is_err:
            return Result.fail(path_res.unwrap_err())
        clean_rel = path_res.unwrap()
        object_key = f"{self._prefix}/{clean_rel}" if self._prefix else clean_rel
        put_res = await self._storage.put_bytes(
            object_key,
            payload_bytes,
            content_type=content_type,
        )
        if put_res.is_err:
            return Result.fail(put_res.unwrap_err())
        return Result.ok(
            FileDropReceipt(
                uri=put_res.unwrap(),
                bytes_written=len(payload_bytes),
                content_type=content_type,
            )
        )


class InMemoryFileDrop:
    """Thread-safe in-memory FileDropPort for fast deterministic tests without filesystem I/O."""

    def __init__(self, *, scheme: str = "memory://gridtwin") -> None:
        self._scheme = scheme.rstrip("/")
        self._lock = threading.Lock()
        self._files: dict[str, tuple[bytes, str]] = {}

    async def drop_file(
        self,
        *,
        relative_path: str,
        payload_bytes: bytes,
        content_type: str = "application/octet-stream",
    ) -> Result[FileDropReceipt, DomainError]:
        path_res = validate_relative_drop_path(relative_path)
        if path_res.is_err:
            return Result.fail(path_res.unwrap_err())
        clean_rel = path_res.unwrap()
        with self._lock:
            self._files[clean_rel] = (payload_bytes, content_type)
        return Result.ok(
            FileDropReceipt(
                uri=f"{self._scheme}/{clean_rel}",
                bytes_written=len(payload_bytes),
                content_type=content_type,
            )
        )

    def get_bytes(self, relative_path: str) -> bytes | None:
        with self._lock:
            entry = self._files.get(relative_path)
            return entry[0] if entry is not None else None

    def list_paths(self) -> tuple[str, ...]:
        with self._lock:
            return tuple(sorted(self._files.keys()))

    def clear(self) -> None:
        with self._lock:
            self._files.clear()


__all__ = [
    "InMemoryFileDrop",
    "LocalDirectoryFileDrop",
    "ObstoreBronzeFileDrop",
    "validate_relative_drop_path",
]
