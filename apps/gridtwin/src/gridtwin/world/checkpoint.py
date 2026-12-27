"""Atomic JSON checkpoint persistence for GridTwin WorldRuntime state."""

from __future__ import annotations

import json
import os
import tempfile
from pathlib import Path

from seedwork import DomainError, JsonDict, Result, ValidationError

CHECKPOINT_SCHEMA_VERSION = 1


class WorldCheckpointStore:
    """Atomic temp-file + os.replace checkpoint persistence for dev/demo restart continuity."""

    def __init__(self, state_path: Path) -> None:
        self._path = state_path.resolve()

    @property
    def path(self) -> Path:
        return self._path

    def save(self, state_payload: JsonDict) -> Result[Path, DomainError]:
        """Atomically persist ``state_payload`` to disk via sibling temp file + os.replace."""
        envelope: JsonDict = {
            "schema_version": CHECKPOINT_SCHEMA_VERSION,
            "state": state_payload,
        }
        try:
            self._path.parent.mkdir(parents=True, exist_ok=True)
            serialized = json.dumps(envelope, indent=2, sort_keys=True)
            fd, tmp_name = tempfile.mkstemp(
                prefix=f".{self._path.name}.",
                suffix=".tmp",
                dir=str(self._path.parent),
            )
            try:
                with os.fdopen(fd, "w", encoding="utf-8") as handle:
                    handle.write(serialized)
                    handle.flush()
                    os.fsync(handle.fileno())
                os.replace(tmp_name, self._path)
            except BaseException:
                if os.path.exists(tmp_name):
                    os.unlink(tmp_name)
                raise
        except OSError as exc:
            return Result.fail(
                ValidationError(
                    code="CHECKPOINT_WRITE_FAILED",
                    message=f"Failed to write GridTwin checkpoint to '{self._path}': {exc}",
                    remediation_hint="Verify GRIDTWIN_STATE_PATH points to a writable directory.",
                )
            )
        return Result.ok(self._path)

    def load(self) -> Result[JsonDict | None, DomainError]:
        """Load persisted checkpoint payload if present; returns Ok(None) when absent."""
        if not self._path.is_file():
            return Result.ok(None)
        try:
            raw_text = self._path.read_text(encoding="utf-8")
            parsed: object = json.loads(raw_text)
        except (OSError, ValueError) as exc:
            return Result.fail(
                ValidationError(
                    code="CHECKPOINT_READ_FAILED",
                    message=f"Failed to read GridTwin checkpoint '{self._path}': {exc}",
                    remediation_hint="Delete the corrupted checkpoint file or call POST /twin/reset.",
                )
            )
        if not isinstance(parsed, dict):
            return Result.fail(
                ValidationError(
                    code="CHECKPOINT_INVALID_FORMAT",
                    message="GridTwin checkpoint root must be a JSON object.",
                    remediation_hint="Delete the checkpoint file or call POST /twin/reset.",
                )
            )
        if parsed.get("schema_version") != CHECKPOINT_SCHEMA_VERSION:
            return Result.fail(
                ValidationError(
                    code="CHECKPOINT_SCHEMA_MISMATCH",
                    message=f"Unsupported checkpoint schema_version: {parsed.get('schema_version')!r}.",
                    remediation_hint="Delete the stale checkpoint file or call POST /twin/reset.",
                )
            )
        state = parsed.get("state")
        if not isinstance(state, dict):
            return Result.fail(
                ValidationError(
                    code="CHECKPOINT_MISSING_STATE",
                    message="GridTwin checkpoint is missing 'state' object.",
                    remediation_hint="Delete the checkpoint file or call POST /twin/reset.",
                )
            )
        return Result.ok(state)

    def clear(self) -> Result[None, DomainError]:
        """Remove checkpoint file if it exists."""
        try:
            if self._path.is_file():
                self._path.unlink()
        except OSError as exc:
            return Result.fail(
                ValidationError(
                    code="CHECKPOINT_DELETE_FAILED",
                    message=f"Failed to delete GridTwin checkpoint '{self._path}': {exc}",
                    remediation_hint="Verify file permissions on GRIDTWIN_STATE_PATH.",
                )
            )
        return Result.ok(None)


__all__ = ["CHECKPOINT_SCHEMA_VERSION", "WorldCheckpointStore"]
