"""Downstream code and published docs must stay on the public surface."""

from __future__ import annotations

import ast
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
DOWNSTREAM = (ROOT.parent / "pcrawl", ROOT.parent / "ck")
DOC_ROOTS = (ROOT / "docs" / "guides", ROOT / "docs" / "reference")


def _python_files(root: Path):
    for path in root.rglob("*.py"):
        if "build" not in path.parts and ".venv" not in path.parts:
            yield path


def test_downstream_imports_no_private_purser_symbols() -> None:
    violations: list[str] = []
    for root in DOWNSTREAM:
        if not root.is_dir():
            continue
        for path in _python_files(root):
            try:
                tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
            except SyntaxError:
                # Sibling checkouts may target a newer Python than this venv.
                continue
            for node in ast.walk(tree):
                if not isinstance(node, ast.ImportFrom):
                    continue
                if node.module is None or not node.module.startswith("purser"):
                    continue
                for alias in node.names:
                    if alias.name.startswith("_"):
                        violations.append(f"{path}: {node.module}.{alias.name}")
    assert not violations, violations


def test_published_docs_do_not_reference_private_pool_attributes() -> None:
    violations: list[str] = []
    for root in DOC_ROOTS:
        if not root.is_dir():
            continue
        for path in root.rglob("*.md"):
            for number, line in enumerate(
                path.read_text(encoding="utf-8").splitlines(), start=1
            ):
                if "pool._" in line:
                    violations.append(f"{path}:{number}")
    assert not violations, violations
