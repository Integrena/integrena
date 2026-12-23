"""Zero-dependency relative Markdown link and documentation hygiene validator."""

from __future__ import annotations

import argparse
import re
import sys
from dataclasses import dataclass
from pathlib import Path
from urllib.parse import unquote

_FENCE_RE = re.compile(r"^\s*(```|~~~)")
_INLINE_CODE_RE = re.compile(r"`[^`]*`")
_LINK_RE = re.compile(r"(?<!!)\[[^\]]*\]\(([^)]+)\)")
_EXTERNAL_PREFIXES: tuple[str, ...] = (
    "http://",
    "https://",
    "mailto:",
    "tel:",
    "data:",
    "file://",
)
_FORBIDDEN_DOC_FILENAMES: frozenset[str] = frozenset({".DS_Store"})
_FORBIDDEN_DOC_SUFFIXES: frozenset[str] = frozenset({".zip"})


@dataclass(frozen=True)
class DocViolation:
    """Single broken relative link or forbidden documentation artifact."""

    path: Path
    line: int
    message: str


def _clean_link_target(raw_target: str) -> str:
    cleaned = raw_target.strip()
    if cleaned.startswith("<") and ">" in cleaned:
        cleaned = cleaned[1 : cleaned.index(">")].strip()
    elif " " in cleaned:
        cleaned = cleaned.split(" ", 1)[0].strip()
    return cleaned


def extract_relative_link_targets(markdown_text: str) -> list[tuple[int, str]]:
    """Pure Markdown parser returning (line_no, relative_target) pairs outside code blocks."""
    results: list[tuple[int, str]] = []
    in_fence = False
    fence_marker = ""

    for line_no, raw_line in enumerate(markdown_text.splitlines(), start=1):
        fence_match = _FENCE_RE.match(raw_line)
        if fence_match:
            marker = fence_match.group(1)
            if not in_fence:
                in_fence = True
                fence_marker = marker
            elif marker == fence_marker:
                in_fence = False
                fence_marker = ""
            continue
        if in_fence:
            continue

        stripped_line = _INLINE_CODE_RE.sub("", raw_line)
        for match in _LINK_RE.finditer(stripped_line):
            target = _clean_link_target(match.group(1))
            if not target or target.startswith("#") or target.startswith(_EXTERNAL_PREFIXES):
                continue
            results.append((line_no, target))
    return results


def _iter_markdown_files(repo_root: Path) -> list[Path]:
    root_mds = [p for p in repo_root.iterdir() if p.is_file() and p.suffix.lower() == ".md"]
    files: list[Path] = sorted(root_mds)
    docs_dir = repo_root / "docs"
    if docs_dir.is_dir():
        files.extend(sorted(docs_dir.rglob("*.md")))
    return files


def _validate_markdown_file(repo_root: Path, md_file: Path) -> list[DocViolation]:
    violations: list[DocViolation] = []
    repo_root_resolved = repo_root.resolve()
    markdown_text = md_file.read_text(encoding="utf-8")

    for line_no, target in extract_relative_link_targets(markdown_text):
        path_part = unquote(target.split("#", 1)[0].split("?", 1)[0])
        if not path_part:
            continue

        candidate = (
            (repo_root_resolved / path_part.lstrip("/")).resolve()
            if path_part.startswith("/")
            else (md_file.parent / path_part).resolve()
        )
        if not candidate.is_relative_to(repo_root_resolved):
            violations.append(
                DocViolation(
                    path=md_file,
                    line=line_no,
                    message=f"relative link escapes repository root: '{target}'",
                )
            )
        elif not candidate.exists():
            violations.append(
                DocViolation(
                    path=md_file,
                    line=line_no,
                    message=f"broken relative link target: '{target}'",
                )
            )
    return violations


def _validate_doc_hygiene(repo_root: Path) -> list[DocViolation]:
    violations: list[DocViolation] = []
    docs_dir = repo_root / "docs"
    if not docs_dir.is_dir():
        return violations

    for entry in sorted(docs_dir.rglob("*")):
        if not entry.is_file():
            continue
        if entry.name in _FORBIDDEN_DOC_FILENAMES:
            violations.append(
                DocViolation(
                    path=entry,
                    line=0,
                    message=f"forbidden OS metadata file in docs/: '{entry.name}'",
                )
            )
        elif entry.suffix.lower() in _FORBIDDEN_DOC_SUFFIXES:
            violations.append(
                DocViolation(
                    path=entry,
                    line=0,
                    message=f"forbidden archive artifact in docs/: '{entry.name}'",
                )
            )
    return violations


def validate_repository_docs(repo_root: Path) -> list[DocViolation]:
    """Validate all relative Markdown links and documentation hygiene rules."""
    violations: list[DocViolation] = []
    for md_file in _iter_markdown_files(repo_root):
        violations.extend(_validate_markdown_file(repo_root, md_file))
    violations.extend(_validate_doc_hygiene(repo_root))
    return violations


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Validate repository Markdown links and hygiene.")
    parser.add_argument(
        "--repo-root",
        type=Path,
        default=Path(__file__).resolve().parents[2],
        help="Repository root directory to validate.",
    )
    args = parser.parse_args(argv)
    repo_root: Path = args.repo_root.resolve()
    md_files = _iter_markdown_files(repo_root)
    violations = validate_repository_docs(repo_root)

    if violations:
        for violation in violations:
            rel = violation.path.resolve().relative_to(repo_root)
            loc = f"{rel}:{violation.line}" if violation.line > 0 else str(rel)
            sys.stderr.write(f"[FAIL] {loc}: {violation.message}\n")
        sys.stderr.write(f"Documentation check failed with {len(violations)} violation(s).\n")
        return 1

    count = len(md_files)
    msg = f"[PASS] Validated {count} Markdown file(s) with 0 broken links and 0 hygiene issues.\n"
    sys.stdout.write(msg)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
