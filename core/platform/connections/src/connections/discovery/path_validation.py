"""Pure CWE-22-safe path containment and glob validation for file-drop inspection."""

from __future__ import annotations

import fnmatch
import posixpath
import re
from collections.abc import Sequence

from seedwork import DomainError, Result, ValidationError

_MAX_DIRECTORY_LENGTH = 512
_MAX_GLOB_LENGTH = 128
_UNSAFE_CONTROL_RE = re.compile(r"[\x00-\x1f\x7f]")


def validate_inspection_directory(directory: str) -> Result[str, DomainError]:
    """Validate and normalize a relative drop directory path, strictly blocking CWE-22 traversal.

    Empty string or ``"/"`` normalizes to ``""`` (root of the connection's drop zone).
    Any ``..`` segment, backslash, control character, or scheme injection fails with
    ``ValidationError(code="PATH_TRAVERSAL_BLOCKED")``.
    """
    raw = directory.strip()
    if len(raw) > _MAX_DIRECTORY_LENGTH:
        return Result.fail(
            ValidationError(
                code="INVALID_INSPECTION_PATH",
                message=f"Directory path exceeds maximum length of {_MAX_DIRECTORY_LENGTH} characters.",
                remediation_hint="Provide a shorter relative directory prefix.",
            )
        )
    if _UNSAFE_CONTROL_RE.search(raw) or "\\" in raw or "://" in raw:
        return Result.fail(
            ValidationError(
                code="PATH_TRAVERSAL_BLOCKED",
                message="Directory path contains forbidden characters or URI scheme.",
                remediation_hint="Provide a relative POSIX path such as 'inbound/drops' without backslashes or '..'.",
            )
        )
    trimmed = raw.lstrip("/")
    if not trimmed or trimmed == ".":
        return Result.ok("")
    segments = [seg for seg in trimmed.split("/") if seg]
    for seg in segments:
        if seg in (".", "..") or ".." in seg:
            return Result.fail(
                ValidationError(
                    code="PATH_TRAVERSAL_BLOCKED",
                    message=f"Path traversal segment '{seg}' is forbidden during directory inspection.",
                    remediation_hint="Remove '.' and '..' segments from the directory path.",
                )
            )
    normalized = posixpath.normpath("/".join(segments))
    if normalized.startswith(("..", "/")) or normalized == ".":
        return Result.fail(
            ValidationError(
                code="PATH_TRAVERSAL_BLOCKED",
                message="Normalized directory path escaped the drop-zone root.",
                remediation_hint="Provide a relative directory path inside the configured drop root.",
            )
        )
    return Result.ok(normalized)


def validate_filename_glob(filename_glob: str | None) -> Result[str, DomainError]:
    """Validate a single-filename glob pattern (e.g. ``*.xml``, ``batch_*.csv``)."""
    raw = (filename_glob or "*").strip()
    if not raw:
        return Result.ok("*")
    if len(raw) > _MAX_GLOB_LENGTH:
        return Result.fail(
            ValidationError(
                code="INVALID_FILENAME_GLOB",
                message=f"Filename glob exceeds maximum length of {_MAX_GLOB_LENGTH} characters.",
                remediation_hint="Provide a concise glob such as '*.xml' or 'batch_*.csv'.",
            )
        )
    if _UNSAFE_CONTROL_RE.search(raw) or "/" in raw or "\\" in raw or ".." in raw:
        return Result.fail(
            ValidationError(
                code="PATH_TRAVERSAL_BLOCKED",
                message=f"Filename glob '{raw}' cannot contain path separators or traversal tokens.",
                remediation_hint="Match filenames only (e.g. '*.xml', 'readings_*.json').",
            )
        )
    return Result.ok(raw)


def matches_filename_glob(key: str, *, filename_glob: str) -> bool:
    """Return True when ``key`` is a non-directory path whose basename matches ``filename_glob``."""
    if key.endswith("/"):
        return False
    basename = posixpath.basename(key)
    return bool(basename and fnmatch.fnmatch(basename, filename_glob))


def filter_keys_by_glob(
    keys: Sequence[str],
    *,
    filename_glob: str,
) -> tuple[str, ...]:
    """Filter object keys whose basename matches ``filename_glob``."""
    return tuple(key for key in keys if matches_filename_glob(key, filename_glob=filename_glob))


__all__ = [
    "filter_keys_by_glob",
    "matches_filename_glob",
    "validate_filename_glob",
    "validate_inspection_directory",
]
