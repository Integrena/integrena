"""Unit tests for scripts.ci.check_docs."""

from __future__ import annotations

from pathlib import Path

import pytest

from scripts.ci.check_docs import (
    extract_relative_link_targets,
    main,
    validate_repository_docs,
)


@pytest.mark.unit
def test_extract_relative_link_targets_ignores_code_blocks() -> None:
    markdown = (
        "[Local](./guide.md#top)\n"
        "Inline `[ignored](./fake.md)`\n"
        "```markdown\n[Fenced](./ignored.md)\n```\n"
    )

    assert extract_relative_link_targets(markdown) == [(1, "./guide.md#top")]


@pytest.mark.unit
def test_extract_relative_link_targets_ignores_external_urls() -> None:
    markdown = "[Local](./guide.md)\n[External](https://example.com)\n[Anchor](#section)\n"

    assert extract_relative_link_targets(markdown) == [(1, "./guide.md")]


@pytest.mark.unit
def test_validate_repository_docs_passes_for_valid_links(tmp_path: Path) -> None:
    (tmp_path / "docs" / "architecture").mkdir(parents=True)
    (tmp_path / "docs" / "architecture" / "overview.md").write_text(
        "# Overview\n", encoding="utf-8"
    )
    (tmp_path / "docs" / "README.md").write_text(
        "[Overview](./architecture/overview.md#top)\n"
        "[External](https://example.com)\n"
        "[Anchor](#section)\n"
        "Inline `[ignored](./does-not-exist.md)` link.\n"
        "```markdown\n[Fenced](./also-ignored.md)\n```\n",
        encoding="utf-8",
    )

    assert validate_repository_docs(tmp_path) == []
    assert main(["--repo-root", str(tmp_path)]) == 0


@pytest.mark.unit
def test_validate_repository_docs_flags_broken_relative_link(tmp_path: Path) -> None:
    (tmp_path / "docs").mkdir()
    (tmp_path / "docs" / "README.md").write_text("[Missing](./missing.md)\n", encoding="utf-8")

    violations = validate_repository_docs(tmp_path)

    assert len(violations) == 1
    assert violations[0].line == 1
    assert "missing.md" in violations[0].message
    assert main(["--repo-root", str(tmp_path)]) == 1


@pytest.mark.unit
def test_validate_repository_docs_rejects_escape_outside_repo_root(tmp_path: Path) -> None:
    repo = tmp_path / "repo"
    (repo / "docs").mkdir(parents=True)
    (tmp_path / "outside.md").write_text("# Outside\n", encoding="utf-8")
    (repo / "docs" / "README.md").write_text("[Escape](../../outside.md)\n", encoding="utf-8")

    violations = validate_repository_docs(repo)

    assert len(violations) == 1
    assert "escapes repository root" in violations[0].message


@pytest.mark.unit
def test_validate_repository_docs_rejects_forbidden_artifacts(tmp_path: Path) -> None:
    (tmp_path / "docs").mkdir()
    (tmp_path / "docs" / ".DS_Store").write_bytes(b"junk")
    (tmp_path / "docs" / "archive.zip").write_bytes(b"PK")

    violations = validate_repository_docs(tmp_path)

    assert len(violations) == 2
    messages = {violation.message for violation in violations}
    assert any(".DS_Store" in message for message in messages)
    assert any("archive.zip" in message for message in messages)
