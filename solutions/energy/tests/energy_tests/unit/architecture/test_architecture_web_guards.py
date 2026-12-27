"""Automated architectural guards enforcing Single Frontend Design System across all web apps."""

from __future__ import annotations

import re
from pathlib import Path

import pytest

from ._arch_guard_helpers import _REPO_ROOT

_RAW_TABLE_TAG_RE = re.compile(r"<(?:Table|TableHeader|TableBody|TableRow|TableCell)\b")
_NEXT_THEMES_IMPORT_RE = re.compile(r"""from\s+['"]next-themes['"]""")
_CUSTOM_SIDEBAR_RE = re.compile(r"<aside\b|bg-sidebar\b")


def _discover_web_app_roots() -> tuple[Path, ...]:
    roots: list[Path] = []
    core_web = _REPO_ROOT / "core" / "services" / "web"
    if core_web.is_dir():
        roots.append(core_web)
    apps_dir = _REPO_ROOT / "apps"
    if apps_dir.is_dir():
        for app_dir in sorted(apps_dir.iterdir()):
            web_dir = app_dir / "web"
            if web_dir.is_dir():
                roots.append(web_dir)
    return tuple(roots)


def _discover_workspace_app_web_roots() -> tuple[Path, ...]:
    apps_dir = _REPO_ROOT / "apps"
    if not apps_dir.is_dir():
        return ()
    return tuple(
        sorted(
            app_dir / "web" for app_dir in apps_dir.iterdir() if (app_dir / "web" / "src").is_dir()
        )
    )


@pytest.mark.unit
def test_web_apps_import_shared_theme_without_local_token_copies() -> None:
    violations: list[str] = []
    for web_root in _discover_web_app_roots():
        css_file = web_root / "src" / "index.css"
        if not css_file.is_file():
            continue
        text = css_file.read_text(encoding="utf-8")
        rel = css_file.relative_to(_REPO_ROOT)
        if '@import "@integrena/ui/theme.css";' not in text:
            violations.append(f"{rel} must import '@integrena/ui/theme.css'")
        for forbidden_token in (":root {", "--sidebar:", "--color-sidebar:"):
            if forbidden_token in text:
                violations.append(
                    f"{rel} duplicates theme token '{forbidden_token}' (must live only in core/ui)"
                )
    assert not violations, "Frontend CSS theme duplication detected:\n" + "\n".join(violations)


@pytest.mark.unit
def test_web_apps_forbid_direct_next_themes_imports() -> None:
    violations: list[str] = []
    for web_root in _discover_web_app_roots():
        src_dir = web_root / "src"
        for ts_file in sorted(src_dir.rglob("*.ts*")):
            if ts_file.suffix not in {".ts", ".tsx"}:
                continue
            text = ts_file.read_text(encoding="utf-8")
            if _NEXT_THEMES_IMPORT_RE.search(text):
                violations.append(
                    f"{ts_file.relative_to(_REPO_ROOT)} imports 'next-themes' directly "
                    "(use AppThemeProvider / useAppTheme / ThemeToggleButton from @integrena/ui)"
                )
    assert not violations, "Dual frontend theme engine detected:\n" + "\n".join(violations)


@pytest.mark.unit
def test_web_apps_use_data_table_not_raw_table_primitives() -> None:
    violations: list[str] = []
    for web_root in _discover_web_app_roots():
        pres_dir = web_root / "src" / "presentation"
        if not pres_dir.is_dir():
            continue
        for tsx_file in sorted(pres_dir.rglob("*.tsx")):
            text = tsx_file.read_text(encoding="utf-8")
            if _RAW_TABLE_TAG_RE.search(text):
                violations.append(
                    f"{tsx_file.relative_to(_REPO_ROOT)} uses raw <Table> primitives "
                    "(must use <DataTable variant='grid'> from @integrena/ui)"
                )
    assert not violations, "Raw <Table> shortcut detected in web app:\n" + "\n".join(violations)


@pytest.mark.unit
def test_web_apps_compose_shared_app_shell_without_custom_sidebar() -> None:
    violations: list[str] = []
    for web_root in _discover_web_app_roots():
        pres_dir = web_root / "src" / "presentation"
        if not pres_dir.is_dir():
            continue
        for tsx_file in sorted(pres_dir.rglob("*.tsx")):
            text = tsx_file.read_text(encoding="utf-8")
            if _CUSTOM_SIDEBAR_RE.search(text):
                violations.append(
                    f"{tsx_file.relative_to(_REPO_ROOT)} hand-rolls custom sidebar chrome "
                    "(must compose <AppShell> from @integrena/ui)"
                )
    assert not violations, "Custom app chrome detected in web app:\n" + "\n".join(violations)


@pytest.mark.unit
def test_workspace_apps_enforce_react_component_loc_ceiling() -> None:
    oversized: list[str] = []
    for web_root in _discover_workspace_app_web_roots():
        pres_dir = web_root / "src" / "presentation"
        if not pres_dir.is_dir():
            continue
        for tsx_file in sorted(pres_dir.rglob("*.tsx")):
            loc = len(tsx_file.read_text(encoding="utf-8").splitlines())
            if loc > 250:
                oversized.append(f"{tsx_file.relative_to(_REPO_ROOT)} ({loc} LOC)")
    assert not oversized, f"Workspace app React files exceeding 250 LOC ceiling: {oversized}"
